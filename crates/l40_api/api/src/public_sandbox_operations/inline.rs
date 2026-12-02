//! The dispatcher's create and lifecycle executors as [`InlineLifecycle`]
//! runs them: an API process executes a claimed operation of a kind in
//! [`INLINE_CAPABLE_KINDS`] with the executor the dispatcher would choose.

use std::sync::Arc;
use std::time::Duration;

use pplx_space_feature_flags::FeatureFlagClient;
use pplx_space_public_api::{OperationKind, OperationState};

use super::{CreateSandboxOperationExecutor, SandboxLifecycleOperationExecutor};
use crate::inline_operations::{
    INLINE_CAPABLE_KINDS, InlineExecution, InlineExecutor, InlineLifecycle, InlineOperations,
};
use crate::public_operation_driver::OperationExecutionResult;
use crate::public_operations::{ClaimedPublicOperation, PublicOperationRequeueReason};

impl InlineExecutor for CreateSandboxOperationExecutor {
    fn execute(&self, operation: ClaimedPublicOperation) -> InlineExecution {
        let executor = self.clone();
        Box::pin(async move { executor.execute(&operation).await.into() })
    }
}

impl InlineExecutor for SandboxLifecycleOperationExecutor {
    fn execute(&self, operation: ClaimedPublicOperation) -> InlineExecution {
        let executor = self.clone();
        Box::pin(async move { executor.execute(&operation).await.into() })
    }
}

/// The dispatcher's executors for the kinds [`InlineLifecycle`] offers,
/// chosen by kind as the dispatcher chooses them.
struct NativeInlineExecutor {
    create: CreateSandboxOperationExecutor,
    lifecycle: SandboxLifecycleOperationExecutor,
}

/// Which of [`NativeInlineExecutor`]'s executors runs a kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NativeExecutorKind {
    Create,
    Lifecycle,
}

impl NativeExecutorKind {
    /// The executor the dispatcher runs `kind` with, for the kinds that can
    /// run inline; `None` for every other kind.
    const fn for_kind(kind: OperationKind) -> Option<Self> {
        match kind {
            OperationKind::CreateSandbox => Some(Self::Create),
            OperationKind::WakeSandbox
            | OperationKind::ResumeSandbox
            | OperationKind::StartSandbox => Some(Self::Lifecycle),
            _ => None,
        }
    }

    /// Whether every kind in `kinds` has an executor.
    const fn cover(kinds: &[OperationKind]) -> bool {
        match kinds {
            [] => true,
            [kind, rest @ ..] => Self::for_kind(*kind).is_some() && Self::cover(rest),
        }
    }
}

// Every kind in `INLINE_CAPABLE_KINDS` has an executor: a kind added there
// without one in `NativeExecutorKind::for_kind` fails the build.
const _: () = assert!(
    NativeExecutorKind::cover(INLINE_CAPABLE_KINDS),
    "a kind in INLINE_CAPABLE_KINDS has no inline executor"
);

impl InlineExecutor for NativeInlineExecutor {
    fn execute(&self, operation: ClaimedPublicOperation) -> InlineExecution {
        match NativeExecutorKind::for_kind(operation.kind) {
            Some(NativeExecutorKind::Create) => InlineExecutor::execute(&self.create, operation),
            Some(NativeExecutorKind::Lifecycle) => {
                InlineExecutor::execute(&self.lifecycle, operation)
            }
            // Only kinds in `INLINE_CAPABLE_KINDS` are offered, so this is not
            // reached; if it were, the operation goes back to the dispatcher,
            // which chooses its own executor, rather than to the wrong one.
            None => Box::pin(std::future::ready(OperationExecutionResult {
                state: OperationState::Queued,
                progress_message: format!(
                    "operation kind {} has no inline executor; left to the dispatcher",
                    operation.kind
                ),
                result_json: None,
                terminal_error_code: None,
                terminal_error_json: None,
                retry_after: Some(Duration::ZERO),
                requeue_reason: PublicOperationRequeueReason::TransientFailure,
            })),
        }
    }
}

impl InlineLifecycle {
    /// The dispatcher's create and lifecycle executors, run by `runner`.
    pub(crate) fn with_native_executors(
        runner: InlineOperations,
        create: CreateSandboxOperationExecutor,
        lifecycle: SandboxLifecycleOperationExecutor,
        feature_flags: FeatureFlagClient,
    ) -> Self {
        Self::new(
            runner,
            Arc::new(NativeInlineExecutor { create, lifecycle }),
            feature_flags,
        )
    }
}
