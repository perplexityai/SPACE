use pplx_space_events::SandboxEventType;
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_substrate::ExecutionActivityKind;
use pplx_space_substrate::activation_class::ClusterActivationClass;

use crate::metrics::requested_size::RequestedKind;

/// Every sandbox action verb the controller cares about. Routes parse incoming
/// HTTP action strings into this enum once via `FromStr`; the controller then
/// dispatches on variants instead of stringly-typed `match action` arms.
///
/// Variants split into two groups:
/// - **HTTP-parseable lifecycle verbs** (`start`, `wake`, …, `enable_snapshots`,
///   `disable_snapshots`). These come from public routes via `FromStr`.
/// - **Internal access-path labels** (`Stats`, `OpenPort`, `Rollback`,
///   `Spaced`, `Update`). These are constructed directly at the call site
///   (they're not user-visible action verbs); they exist so the drain-guard
///   409 body and metrics name the operation the user actually invoked rather
///   than a misleading literal like `"wake"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SandboxAction {
    Start,
    Wake,
    ImplicitWake(ExecutionActivityKind),
    Resume,
    Restore,
    Suspend,
    Stop,
    Kill,
    Pause,
    Checkpoint,
    EnableSnapshots,
    DisableSnapshots,
    Stats,
    OpenPort,
    Rollback,
    Spaced,
    Update,
}

impl SandboxAction {
    pub fn wake_activity(self) -> Option<ExecutionActivityKind> {
        match self {
            Self::ImplicitWake(activity) => Some(activity),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Wake | Self::ImplicitWake(_) => "wake",
            Self::Resume => "resume",
            Self::Restore => "restore",
            Self::Suspend => "suspend",
            Self::Stop => "stop",
            Self::Kill => "kill",
            Self::Pause => "pause",
            Self::Checkpoint => "checkpoint",
            Self::EnableSnapshots => "enable_snapshots",
            Self::DisableSnapshots => "disable_snapshots",
            Self::Stats => "stats",
            Self::OpenPort => "open_port",
            Self::Rollback => "rollback",
            Self::Spaced => "spaced",
            Self::Update => "update",
        }
    }

    /// Lifecycle verbs that would (re)place the sandbox onto its current
    /// `active_node_id` or otherwise race the node-drain reconciler. When the
    /// resident node is mid-drain these are rejected with a structured 409 so
    /// callers stop fighting the migration pipeline.
    ///
    /// Cleanup actions (`stop`, `kill`, `delete`) and `suspend` are allowed
    /// through because they either help the reconciler finish (suspend/kill)
    /// or do not touch placement. Note: `pause` and `checkpoint` are *not*
    /// allowed through — they are drain-gated separately inside `action()`
    /// because the k8s `runtime_client` would `ensure_pod_exists` for a
    /// recoverable-live sandbox whose pod IP is gone, racing the reconciler.
    pub fn affects_lifecycle(self) -> bool {
        matches!(
            self,
            Self::Start | Self::Wake | Self::ImplicitWake(_) | Self::Resume | Self::Restore
        )
    }

    /// Classify lifecycle actions that add an execution onto a node for
    /// cluster-wide activation admission. Cold create is handled separately:
    /// it is not a `SandboxAction` because it creates the sandbox row before
    /// the lifecycle action surface exists.
    pub fn activation_class(
        self,
        lifecycle: Option<SandboxLifecycle>,
    ) -> Option<ClusterActivationClass> {
        match self {
            // Start adds runtime placement only from a not-yet-running
            // lifecycle. Against an already-running/in-flight/terminal sandbox
            // (started/starting/creating/restoring/failed/deleting) it is a
            // no-op, a join of in-flight work, or a reject, so it must not spend
            // an activation token. No lifecycle context (the internal execute
            // path) charges conservatively as cold.
            Self::Start => match lifecycle {
                Some(SandboxLifecycle::Created) | Some(SandboxLifecycle::Stopped) | None => {
                    Some(ClusterActivationClass::Cold)
                }
                // `start` on a suspended sandbox loads a snapshot — the
                // substrate routes it through the restore machinery — so it's a
                // restore activation and must be charged as one.
                Some(SandboxLifecycle::Suspended) => Some(ClusterActivationClass::Restore),
                Some(_) => None,
            },
            // Restore only adds runtime placement from a suspended snapshot.
            // ECW `resume` maps to `Restore`; against an already-active or
            // otherwise non-suspended sandbox it is a no-op reconnect that must
            // not spend a shared activation token. With no lifecycle context
            // (the internal execute path), charge conservatively.
            Self::Restore => match lifecycle {
                Some(SandboxLifecycle::Suspended) | None => Some(ClusterActivationClass::Restore),
                Some(_) => None,
            },
            Self::Wake | Self::ImplicitWake(_) => match lifecycle? {
                SandboxLifecycle::Created | SandboxLifecycle::Stopped => {
                    Some(ClusterActivationClass::Cold)
                }
                SandboxLifecycle::Suspended => Some(ClusterActivationClass::Restore),
                _ => None,
            },
            _ => None,
        }
    }

    /// Which requested-size sample this action records from the sandbox's
    /// lifecycle at entry, if any. An action that activates a dormant
    /// sandbox records `Activate`; resuming a `paused` sandbox, which is
    /// still resident in memory, records `Resume`, whether the caller asked
    /// to resume or to wake (an ECW connect wakes). Anything else, such as an
    /// action on a running sandbox, records nothing.
    pub fn requested_size_kind(self, lifecycle: Option<SandboxLifecycle>) -> Option<RequestedKind> {
        if self.activation_class(lifecycle).is_some() {
            Some(RequestedKind::Activate)
        } else if lifecycle == Some(SandboxLifecycle::Paused)
            && matches!(self, Self::Resume | Self::Wake | Self::ImplicitWake(_))
        {
            Some(RequestedKind::Resume)
        } else {
            None
        }
    }

    pub fn pause_or_checkpoint(self) -> bool {
        matches!(self, Self::Pause | Self::Checkpoint)
    }

    pub fn is_snapshot_policy(self) -> bool {
        matches!(self, Self::EnableSnapshots | Self::DisableSnapshots)
    }

    pub fn is_stop_or_kill(self) -> bool {
        matches!(self, Self::Stop | Self::Kill)
    }

    pub fn requested_event(self) -> Option<SandboxEventType> {
        Some(match self {
            Self::Start => SandboxEventType::StartRequested,
            Self::Wake | Self::ImplicitWake(_) => SandboxEventType::WakeRequested,
            Self::Resume => SandboxEventType::ResumeRequested,
            Self::Restore => SandboxEventType::RestoreRequested,
            Self::Suspend => SandboxEventType::SuspendRequested,
            Self::Stop => SandboxEventType::StopRequested,
            Self::Kill => SandboxEventType::KillRequested,
            Self::Pause => SandboxEventType::PauseRequested,
            Self::Checkpoint => SandboxEventType::CheckpointRequested,
            Self::EnableSnapshots | Self::DisableSnapshots => {
                SandboxEventType::SnapshotPolicyUpdateRequested
            }
            Self::Stats | Self::OpenPort | Self::Rollback | Self::Spaced | Self::Update => {
                return None;
            }
        })
    }

    pub fn completed_event(self) -> Option<SandboxEventType> {
        Some(match self {
            Self::Start => SandboxEventType::StartCompleted,
            Self::Wake | Self::ImplicitWake(_) => SandboxEventType::WakeCompleted,
            Self::Resume => SandboxEventType::ResumeCompleted,
            Self::Restore => SandboxEventType::RestoreCompleted,
            Self::Suspend => SandboxEventType::SuspendCompleted,
            Self::Stop => SandboxEventType::StopCompleted,
            Self::Kill => SandboxEventType::KillCompleted,
            Self::Pause => SandboxEventType::PauseCompleted,
            Self::Checkpoint => SandboxEventType::CheckpointCompleted,
            Self::EnableSnapshots | Self::DisableSnapshots => {
                SandboxEventType::SnapshotPolicyUpdateCompleted
            }
            Self::Stats | Self::OpenPort | Self::Rollback | Self::Spaced | Self::Update => {
                return None;
            }
        })
    }

    pub fn failed_event(self) -> Option<SandboxEventType> {
        Some(match self {
            Self::Start => SandboxEventType::StartFailed,
            Self::Wake | Self::ImplicitWake(_) => SandboxEventType::WakeFailed,
            Self::Resume => SandboxEventType::ResumeFailed,
            Self::Restore => SandboxEventType::RestoreFailed,
            Self::Suspend => SandboxEventType::SuspendFailed,
            Self::Stop => SandboxEventType::StopFailed,
            Self::Kill => SandboxEventType::KillFailed,
            Self::Pause => SandboxEventType::PauseFailed,
            Self::Checkpoint => SandboxEventType::CheckpointFailed,
            Self::EnableSnapshots | Self::DisableSnapshots => {
                SandboxEventType::SnapshotPolicyUpdateFailed
            }
            Self::Stats | Self::OpenPort | Self::Rollback | Self::Spaced | Self::Update => {
                return None;
            }
        })
    }
}

impl std::fmt::Display for SandboxAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for SandboxAction {
    type Err = UnknownSandboxActionError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "start" => Self::Start,
            "wake" => Self::Wake,
            "resume" => Self::Resume,
            "restore" => Self::Restore,
            "suspend" => Self::Suspend,
            "stop" => Self::Stop,
            "kill" => Self::Kill,
            "pause" => Self::Pause,
            "checkpoint" => Self::Checkpoint,
            "enable_snapshots" => Self::EnableSnapshots,
            "disable_snapshots" => Self::DisableSnapshots,
            _ => return Err(UnknownSandboxActionError(s.to_owned())),
        })
    }
}

impl TryFrom<pplx_space_public_api::SandboxLifecycleAction> for SandboxAction {
    type Error = UnknownSandboxActionError;

    fn try_from(
        action: pplx_space_public_api::SandboxLifecycleAction,
    ) -> Result<Self, Self::Error> {
        Ok(match action {
            pplx_space_public_api::SandboxLifecycleAction::Start => Self::Start,
            pplx_space_public_api::SandboxLifecycleAction::Stop => Self::Stop,
            pplx_space_public_api::SandboxLifecycleAction::Pause => Self::Pause,
            pplx_space_public_api::SandboxLifecycleAction::Resume => Self::Resume,
            pplx_space_public_api::SandboxLifecycleAction::Suspend => Self::Suspend,
            pplx_space_public_api::SandboxLifecycleAction::Restore => Self::Restore,
            pplx_space_public_api::SandboxLifecycleAction::Wake => Self::Wake,
            pplx_space_public_api::SandboxLifecycleAction::Kill => Self::Kill,
            pplx_space_public_api::SandboxLifecycleAction::Checkpoint => Self::Checkpoint,
            pplx_space_public_api::SandboxLifecycleAction::EnableSnapshots => Self::EnableSnapshots,
            pplx_space_public_api::SandboxLifecycleAction::DisableSnapshots => {
                Self::DisableSnapshots
            }
            pplx_space_public_api::SandboxLifecycleAction::Rollback => Self::Rollback,
            pplx_space_public_api::SandboxLifecycleAction::Delete => {
                return Err(UnknownSandboxActionError(action.as_str().to_owned()));
            }
        })
    }
}

#[derive(Debug, thiserror::Error)]
#[error("Unknown action: {0}")]
pub struct UnknownSandboxActionError(pub String);

/// Sandbox lifecycle status string returned from `action()` and written into
/// `sandboxes.lifecycle`. `None` from the return tuple means "preserve the
/// current lifecycle" (e.g. snapshot-policy and checkpoint updates).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SandboxLifecycleStatus {
    Started,
    Paused,
    Stopped,
    Suspended,
    Unknown,
}

impl SandboxLifecycleStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Paused => "paused",
            Self::Stopped => "stopped",
            Self::Suspended => "suspended",
            Self::Unknown => "unknown",
        }
    }
}

impl std::fmt::Display for SandboxLifecycleStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests;
