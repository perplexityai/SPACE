//! The metrics of the volume settings.

use pplx_space_metrics_emit::{counter, tag};

/// A process started with the BYOK switch on. `volumes` is `on`, `off` or
/// `unknown`.
pub(crate) fn byok_refusal_configured(volumes: &'static str) {
    counter(
        "volume.byok_refusal_configured",
        1,
        &[tag("volumes", volumes)],
    );
}
