//! `VolumeSlots` guest-facing service. A guest asks what the host holds in a
//! disk slot of its sandbox before it takes a mount or an unmount. This host
//! does not hold the slots: it asks host control once for each question and
//! answers what host control answers, unchanged.
//!
//! The guest is not trusted. A question passes the peer check of the
//! guest-facing listener, at most [`SLOT_QUESTION_LIMIT`] questions are taken
//! in [`SLOT_QUESTION_WINDOW`], and a failure of host control reaches the
//! guest as its status code alone: the text of the failure stays in the log
//! of this host.
//!
//! The questions go over a connection of their own, made at the first
//! question, so a sandbox whose guest never asks opens none.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use pplx_space_spaced_client::lazy_client::FailedGeneration;
use pplx_space_spaced_client::{LazyClient, RetryContext, RetryPolicy};
use pplx_space_spaced_guest_protocol::proto::volumes::{
    GetVolumeSlotRequest, GetVolumeSlotResponse,
};
use pplx_space_spaced_protocol::proto::bridge_host::volume_slots_server::VolumeSlots;
use pplx_space_spaced_protocol::proto::host_control::volume_slots_client::VolumeSlotsClient;
use tonic::{Request, Response, Status};

use crate::SpacedHostService;

const COMMAND: &str = "host_control_get_volume_slot";
// An honest guest asks once for each mount or unmount it runs.
const SLOT_QUESTION_LIMIT: usize = 32;
const SLOT_QUESTION_WINDOW: Duration = Duration::from_secs(1);
// The connect is inside this time. It is half of the ten seconds a guest
// waits for a call to this host, so a guest that waits gets the answer of
// this host and not its own time-out.
const SLOT_QUESTION_TIMEOUT: Duration = Duration::from_secs(5);

/// What this host keeps for the questions of its guest: the connection to
/// host control they go over, and when the last of them came.
#[derive(Default)]
pub(super) struct SlotQuestions {
    client: LazyClient<VolumeSlotsClient<tonic::transport::Channel>>,
    arrivals: std::sync::Mutex<VecDeque<Instant>>,
}

impl SlotQuestions {
    /// Takes a question that comes at the instant `clock` gives, or refuses it
    /// when [`SLOT_QUESTION_LIMIT`] were taken in the
    /// [`SLOT_QUESTION_WINDOW`] before it. A refused question does not count.
    ///
    /// The clock is read under the lock, so the instants are taken in their
    /// order. An instant before the last one taken is refused: the questions
    /// that had left its window are no longer kept.
    fn admit_by(&self, clock: impl FnOnce() -> Instant) -> bool {
        // The queue holds no state that a panic can leave half written.
        let mut arrivals = self
            .arrivals
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = clock();
        if arrivals.back().is_some_and(|last| now < *last) {
            return false;
        }
        while arrivals
            .front()
            .is_some_and(|arrival| now.duration_since(*arrival) >= SLOT_QUESTION_WINDOW)
        {
            arrivals.pop_front();
        }
        if arrivals.len() >= SLOT_QUESTION_LIMIT {
            return false;
        }
        arrivals.push_back(now);
        true
    }

    #[cfg(test)]
    fn admit(&self, now: Instant) -> bool {
        self.admit_by(|| now)
    }
}

#[tonic::async_trait]
impl VolumeSlots for SpacedHostService {
    async fn get(
        &self,
        request: Request<GetVolumeSlotRequest>,
    ) -> Result<Response<GetVolumeSlotResponse>, Status> {
        self.authorize_bridge_host_peer(&request)?;
        // The runtime's clock, which a test can hold still.
        if !self
            .inner
            .slot_questions
            .admit_by(|| tokio::time::Instant::now().into_std())
        {
            return Err(Status::resource_exhausted(
                "guest volume slot question rate limit exceeded",
            ));
        }
        let slot = request.into_inner().slot;
        match self.ask_host_control(slot).await {
            Ok(answer) => Ok(Response::new(answer)),
            Err(error) => {
                tracing::warn!(
                    %error,
                    slot,
                    command = "bridge_host_get_volume_slot",
                    "host control did not say what the volume slot holds"
                );
                Err(Status::new(
                    error.code(),
                    "the host could not learn what the volume slot holds",
                ))
            }
        }
    }
}

impl SpacedHostService {
    /// One question to host control, not sent again. It ends at
    /// [`SLOT_QUESTION_TIMEOUT`], when this host shuts down, or when the
    /// caller drops it.
    async fn ask_host_control(&self, slot: u32) -> Result<GetVolumeSlotResponse, Status> {
        let client = &self.inner.slot_questions.client;
        let failed_generation = FailedGeneration::default();
        pplx_space_spaced_client::retry_status_with_context_and_retry_hook(
            "sandbox host control",
            COMMAND,
            RetryPolicy::none(),
            RetryContext::with_timeout(SLOT_QUESTION_TIMEOUT)
                .with_cancellation(self.inner.shutdown.clone()),
            || {
                let failed_generation = failed_generation.clone();
                async move {
                    let lease = client
                        .get_or_connect_with_generation(|| async {
                            pplx_space_spaced_client::connect_uds_channel(
                                "sandbox host control",
                                &self.inner.host_control_socket_path,
                            )
                            .await
                            .map(VolumeSlotsClient::new)
                        })
                        .await
                        .map_err(|error| Status::unavailable(error.to_string()))?;
                    failed_generation.set(lease.generation());
                    let answer = lease
                        .into_client()
                        .get(GetVolumeSlotRequest { slot })
                        .await?;
                    failed_generation.clear();
                    client.set_connected();
                    Ok(answer.into_inner())
                }
            },
            // A connection that failed or did not answer in time is not used
            // for the next question.
            || {
                let failed_generation = failed_generation.clone();
                async move { failed_generation.invalidate(client).await }
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests;
