#[derive(Debug, thiserror::Error)]
pub enum GuestError {
    #[error("{host} not ready after {timeout_secs}s")]
    NotReady { host: String, timeout_secs: u64 },
    #[error("bounded guest operation timed out or exceeded its output limit")]
    BoundedOperation,
    #[error("copy archive transfer failed: {0}")]
    CopyIo(#[source] std::io::Error),
    #[error("copy payload error: {0}")]
    CopyPayload(String),
    #[error("spaced host connection failed: {0}")]
    SpacedConnect(String),
    #[error("spaced guest RPC failed: {0}")]
    SpacedRpc(String),
    #[error("guest command exited with status {exit_code}")]
    SpacedCommandExit { exit_code: i32 },
    #[error("guest command terminated by signal {signal:?}")]
    SpacedCommandSignaled { signal: Option<i32> },
    #[error("guest command timed out")]
    SpacedCommandTimedOut,
}

impl GuestError {
    /// The bounded cause metrics report for a guest operation's failure.
    pub fn error_kind(&self) -> crate::TemplateBuildErrorKind {
        match self {
            Self::NotReady { .. } | Self::BoundedOperation | Self::SpacedCommandTimedOut => {
                crate::TemplateBuildErrorKind::Timeout
            }
            Self::CopyIo(_)
            | Self::CopyPayload(_)
            | Self::SpacedConnect(_)
            | Self::SpacedRpc(_)
            | Self::SpacedCommandExit { .. }
            | Self::SpacedCommandSignaled { .. } => crate::TemplateBuildErrorKind::Other,
        }
    }

    /// The same, for a recipe step: there a command that ran and failed, or a
    /// payload it could not copy, is the recipe's own failure.
    pub fn recipe_step_error_kind(&self) -> crate::TemplateBuildErrorKind {
        match self {
            Self::CopyPayload(_)
            | Self::SpacedCommandExit { .. }
            | Self::SpacedCommandSignaled { .. } => crate::TemplateBuildErrorKind::Recipe,
            error => error.error_kind(),
        }
    }
}

impl crate::BuildFailureKind for GuestError {
    fn error_kind(&self) -> crate::TemplateBuildErrorKind {
        GuestError::error_kind(self)
    }
}
