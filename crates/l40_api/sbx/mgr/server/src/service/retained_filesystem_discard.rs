//! An operator's delete of a sandbox whose retained filesystem may be its only
//! copy.
//!
//! An interrupted suspend that leaves no usable capture of its own quarantines
//! its row with `suspend_publish_failed_no_artifact_runtime_gone` (or
//! `suspend_capture_unresolved`), and a restore-upgrade retention hold marks
//! the row with `restore_upgrade_retained_backup`. Nothing recovers such a row
//! automatically, and an ordinary delete refuses it
//! (`SandboxEraseSafety::RetainedFilesystemOnlyCopy`), so on a Kubernetes node
//! its pod's teardown is refused and the pod stays Terminating. A discard
//! delete is the operator's way out: an operator on the node accepts losing
//! that retained filesystem/backup, says why, and the delete proceeds once
//! the capture checks pass. It applies to no other row. A cluster-deleted
//! report's eviction refuses such a row too, so it stays for the discard even
//! after the control plane has deleted the sandbox.

use std::ffi::OsStr;
use std::fmt;
use std::time::Duration;

use super::suspend_snapshot_publication::SUSPEND_ATTEMPT_RECOVERY_WINDOW;

/// The `operation` a discard delete's `delete_requested` event carries, beside
/// the operator's reason in `reason`.
pub(crate) const DISCARD_OPERATION: &str = "discard_retained_filesystem";

/// How long an operator's discard refuses from its suspend attempt's start,
/// in seconds. Only the discard reads it: recovery keeps
/// [`SUSPEND_ATTEMPT_RECOVERY_WINDOW`], and the discard's other checks still
/// apply when it is 0.
pub(crate) const DISCARD_WAIT_ENV: &str = "SPACE_SBXMGR_DISCARD_WAIT_SECS";

/// The configured discard window: unset or empty is the full recovery window,
/// as is a value that isn't a whole number of seconds, with a warning.
pub(crate) fn discard_attempt_window_from_env() -> Duration {
    let value = std::env::var_os(DISCARD_WAIT_ENV);
    let window = discard_attempt_window(value.as_deref());
    if window < SUSPEND_ATTEMPT_RECOVERY_WINDOW {
        tracing::info!(
            env = DISCARD_WAIT_ENV,
            window_secs = window.as_secs(),
            "discard deletes wait less than the suspend recovery window"
        );
    }
    window
}

fn discard_attempt_window(value: Option<&OsStr>) -> Duration {
    let Some(value) = value.filter(|value| !value.is_empty()) else {
        return SUSPEND_ATTEMPT_RECOVERY_WINDOW;
    };
    match value.to_str().map(|value| value.trim().parse::<u64>()) {
        Some(Ok(seconds)) => Duration::from_secs(seconds),
        _ => {
            tracing::warn!(
                env = DISCARD_WAIT_ENV,
                "not a whole number of seconds; discard deletes wait the full recovery window"
            );
            SUSPEND_ATTEMPT_RECOVERY_WINDOW
        }
    }
}

/// How long an attempt started at `started_at` (epoch seconds) stays inside
/// `window` from `now`; `None` once it's outside. A clock that moved backward
/// reads as inside it, for longer than the window, except that nothing is
/// inside a zero window.
pub(crate) fn attempt_window_remaining(
    started_at: i64,
    now: i64,
    window: Duration,
) -> Option<Duration> {
    if window.is_zero() {
        return None;
    }
    let window = i64::try_from(window.as_secs()).unwrap_or(i64::MAX);
    let remaining = window.saturating_sub(now.saturating_sub(started_at));
    u64::try_from(remaining)
        .ok()
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
}

/// The longest operator reason a discard accepts, in characters.
pub(crate) const MAX_DISCARD_REASON_CHARS: usize = 512;

/// Why an operator discarded a retained filesystem: non-empty after trimming,
/// at most [`MAX_DISCARD_REASON_CHARS`] characters, and free of control,
/// line-separator, invisible-format and bidirectional characters, so it
/// reads as one line, in order and in full, in an event and a log line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DiscardReason(String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum DiscardReasonError {
    #[error("a discard needs a reason")]
    Empty,
    #[error("a discard reason is at most {MAX_DISCARD_REASON_CHARS} characters, got {0}")]
    TooLong(usize),
    #[error(
        "a discard reason can't contain control, line-separator, zero-width or bidirectional characters"
    )]
    ControlCharacter,
}

impl DiscardReason {
    pub(crate) fn parse(raw: &str) -> Result<Self, DiscardReasonError> {
        let reason = raw.trim();
        if reason.is_empty() {
            return Err(DiscardReasonError::Empty);
        }
        let chars = reason.chars().count();
        if chars > MAX_DISCARD_REASON_CHARS {
            return Err(DiscardReasonError::TooLong(chars));
        }
        if reason.chars().any(|c| {
            c.is_control()
                || matches!(
                    c,
                    '\u{00AD}'
                        | '\u{061C}'
                        | '\u{180E}'
                        | '\u{2028}'
                        | '\u{2029}'
                        | '\u{200E}'
                        | '\u{200F}'
                        | '\u{FEFF}'
                )
                || ('\u{200B}'..='\u{200D}').contains(&c)
                || ('\u{202A}'..='\u{202E}').contains(&c)
                // Word joiner, invisible operators, bidirectional isolates and
                // the deprecated format controls.
                || ('\u{2060}'..='\u{206F}').contains(&c)
                || ('\u{FFF9}'..='\u{FFFB}').contains(&c)
                // Tag characters, which can spell invisible text.
                || ('\u{E0000}'..='\u{E007F}').contains(&c)
        }) {
            return Err(DiscardReasonError::ControlCharacter);
        }
        Ok(Self(reason.to_owned()))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DiscardReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests;
