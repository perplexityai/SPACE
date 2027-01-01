//! Rollback planning and reporting modules for `space-admin-cli runtime upgrade rollback`.

pub(super) const WARM_POOL_CHECK: &str = "warm-pool list";

#[allow(
    dead_code,
    reason = "consumed by the `runtime upgrade rollback` command handler"
)]
pub(super) mod plan;
#[allow(
    dead_code,
    reason = "consumed by the `runtime upgrade rollback` command handler"
)]
pub(super) mod report;

#[cfg(test)]
mod plan_tests;
