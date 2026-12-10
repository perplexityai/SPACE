use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tonic::Status;

#[derive(Clone)]
pub struct TransferAdmission {
    state: Arc<Mutex<TransferAdmissionState>>,
    idle: Arc<tokio::sync::Notify>,
    waits_ended: CancellationToken,
}

#[derive(Default)]
struct TransferAdmissionState {
    phase: AdmissionPhase,
    admitted: usize,
}

/// Which state mutations volume-manager admits during its lifetime.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum AdmissionPhase {
    #[default]
    Open,
    /// Shutting down: queued submissions are persisted for the successor,
    /// which recovers them, and everything else is refused.
    HandingOff,
    Closed,
}

pub(super) struct TransferAdmissionLease {
    admission: TransferAdmission,
}

const HANDOFF_REFUSAL: &str = "volume-manager is handing off; retry transfer submission";

impl TransferAdmission {
    pub fn open() -> Self {
        Self {
            state: Arc::new(Mutex::new(TransferAdmissionState::default())),
            idle: Arc::new(tokio::sync::Notify::new()),
            waits_ended: CancellationToken::new(),
        }
    }

    /// Admit a mutation that needs this process to act on it: a transfer the
    /// caller waits for, an attachment, or a cancellation.
    pub(super) fn enter(&self) -> Result<TransferAdmissionLease, Status> {
        self.enter_in(&[AdmissionPhase::Open])
    }

    /// Admit a submission that only persists a transfer. While handing off,
    /// the job stays pending and the successor runs it.
    pub(super) fn enter_queued(&self) -> Result<TransferAdmissionLease, Status> {
        self.enter_in(&[AdmissionPhase::Open, AdmissionPhase::HandingOff])
    }

    fn enter_in(&self, phases: &[AdmissionPhase]) -> Result<TransferAdmissionLease, Status> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Status::internal("volume-manager transfer admission mutex poisoned"))?;
        if !phases.contains(&state.phase) {
            return Err(Status::unavailable(HANDOFF_REFUSAL));
        }
        state.admitted += 1;
        Ok(TransferAdmissionLease {
            admission: self.clone(),
        })
    }

    /// Refuses every mutation except queued transfer submissions, which keep
    /// being persisted for the successor while running transfers finish.
    pub fn hand_off(&self) {
        match self.state.lock() {
            Ok(mut state) if state.phase == AdmissionPhase::Open => {
                state.phase = AdmissionPhase::HandingOff;
            }
            Ok(_) => {}
            Err(error) => {
                tracing::error!(%error, "volume-manager transfer admission mutex poisoned")
            }
        }
    }

    /// Atomically rejects new state mutations. Existing polling remains
    /// available while admitted mutations reach a durable boundary.
    pub fn close(&self) {
        match self.state.lock() {
            Ok(mut state) => state.phase = AdmissionPhase::Closed,
            Err(error) => {
                tracing::error!(%error, "volume-manager transfer admission mutex poisoned")
            }
        }
    }

    /// Answers every wait for a transfer this process will not finish with a
    /// retryable refusal, so callers ask the successor instead of holding the
    /// server open.
    pub fn end_waits(&self) {
        self.waits_ended.cancel();
    }

    pub(super) async fn until_waits_end<T>(
        &self,
        wait: impl std::future::Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        tokio::select! {
            result = wait => result,
            _ = self.waits_ended.cancelled() => Err(Status::unavailable(HANDOFF_REFUSAL)),
        }
    }

    /// Waits until every submission admitted before [`Self::close`] has
    /// either durably registered its job or returned an error.
    pub async fn wait_for_idle(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            // `Notify::notified()` is not registered until first poll. Enable
            // it before inspecting the counter so a final lease drop between
            // the state read and await cannot lose `notify_waiters()`.
            notified.as_mut().enable();
            let admitted = match self.state.lock() {
                Ok(state) => state.admitted,
                Err(error) => {
                    tracing::error!(%error, "volume-manager transfer admission mutex poisoned");
                    return false;
                }
            };
            if admitted == 0 {
                return true;
            }
            if tokio::time::timeout_at(deadline, &mut notified)
                .await
                .is_err()
            {
                return false;
            }
        }
    }
}

impl Drop for TransferAdmissionLease {
    fn drop(&mut self) {
        let Ok(mut state) = self.admission.state.lock() else {
            tracing::error!("volume-manager transfer admission mutex poisoned while leaving");
            return;
        };
        state.admitted = state.admitted.saturating_sub(1);
        if state.admitted == 0 {
            self.admission.idle.notify_waiters();
        }
    }
}
