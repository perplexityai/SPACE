//! Runtime upgrades decided when a sandbox resumes or starts.
//!
//! * `runtime_upgrade.activation.decision` (counter): one per resume or start
//!   the decision ran for. Tags: `activation` (`start` or `restore`), `plan`
//!   (`as_recorded`, `restore_on_default`, `cold_boot_restore`,
//!   `drop_memory_and_cold_boot`, `cold_boot_upgrade`, `stranded`,
//!   `restore_on_default_refused` for a memory-edge restore refused while the
//!   environment placement gate evaluates, or `unattributed` when no recorded
//!   execution names an environment the catalog knows), and `cause` (`blocked`,
//!   `unlisted`, `memory_retired`, `deprecated`, `restore_pair`, or `none` when
//!   the environment still executes). `as_recorded` with cause `deprecated` is a
//!   start that stayed on its deprecated environment because the gate is `on`
//!   and its disk node doesn't publish the default.

use pplx_space_metrics_emit::{counter, tag};

/// Count one resume- or start-time runtime upgrade decision.
pub fn activation_decision(activation: &'static str, plan: &'static str, cause: &'static str) {
    counter(
        "runtime_upgrade.activation.decision",
        1,
        &[
            tag("activation", activation),
            tag("plan", plan),
            tag("cause", cause),
        ],
    );
}
