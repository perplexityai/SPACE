//! The test, the seal and the read of rows of a sandbox's volumes, and the list
//! of what a node has not sealed or stored. Each call is sent once and waits no
//! longer than the caller says, nor than its own limit. A caller that gets no
//! clear answer is told that the outcome is unknown. A reply names the boot of
//! the node that answered, except UNSUPPORTED: a node without the method cannot
//! name one.

use std::time::Duration;

use pplx_space_node_mgr_protocol::volume_seal::VolumeSealRequestError;
use tonic::{Code, Response, Status};

use crate::NodeManagerGrpcClient;
use crate::proto::{
    ListUnstoredSandboxVolumesRequest, ListUnstoredSandboxVolumesResponse,
    ReadSandboxVolumeRowsRequest, ReadSandboxVolumeRowsResponse, SealSandboxVolumesRequest,
    SealSandboxVolumesResponse, TestSandboxVolumeSealRequest, TestSandboxVolumeSealResponse,
    list_unstored_sandbox_volumes_response::Outcome as UnstoredOutcome,
    read_sandbox_volume_rows_response::Outcome as RowsOutcome,
    seal_sandbox_volumes_response::Outcome as SealOutcome,
    test_sandbox_volume_seal_response::Outcome as TestOutcome,
};
use crate::volume_point::send_once;

/// The longest wait of a test of a seal.
pub const MAX_SEAL_TEST_CALL_TIME: Duration = Duration::from_secs(35);
/// The longest wait of a seal.
pub const MAX_SEAL_CALL_TIME: Duration = Duration::from_secs(25);
/// How much longer a read of rows may take than the wait that it asks for.
pub const ROWS_CALL_MARGIN: Duration = Duration::from_secs(5);
/// The longest wait of the list of unsealed and unstored volumes.
pub const MAX_UNSTORED_LIST_CALL_TIME: Duration = Duration::from_secs(10);

/// Why a call was not sent.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VolumeSealCallError {
    #[error(transparent)]
    Request(#[from] VolumeSealRequestError),
    #[error("no time is left for the call")]
    NoTimeLeft,
}

fn call_time(time_left: Duration, limit: Duration) -> Result<Duration, VolumeSealCallError> {
    if time_left.is_zero() {
        return Err(VolumeSealCallError::NoTimeLeft);
    }
    Ok(time_left.min(limit))
}

/// Checks the request and sends it once. An error means that nothing was sent.
/// A node that does not know the call answers UNSUPPORTED; a lost or
/// unreadable reply answers OUTCOME_UNKNOWN with no volumes.
pub async fn test_sandbox_volume_seal_once(
    client: &mut NodeManagerGrpcClient,
    request: TestSandboxVolumeSealRequest,
    time_left: Duration,
) -> Result<TestSandboxVolumeSealResponse, VolumeSealCallError> {
    request.validate()?;
    let time = call_time(time_left, MAX_SEAL_TEST_CALL_TIME)?;
    Ok(test_reply(
        send_once(request, time, |request| {
            client.test_sandbox_volume_seal(request)
        })
        .await,
    ))
}

/// As [`test_sandbox_volume_seal_once`]. After OUTCOME_UNKNOWN the volumes may
/// be sealed; a repeat carries the same `try_id`.
pub async fn seal_sandbox_volumes_once(
    client: &mut NodeManagerGrpcClient,
    request: SealSandboxVolumesRequest,
    time_left: Duration,
) -> Result<SealSandboxVolumesResponse, VolumeSealCallError> {
    request.validate()?;
    let time = call_time(time_left, MAX_SEAL_CALL_TIME)?;
    Ok(seal_reply(
        send_once(request, time, |request| {
            client.seal_sandbox_volumes(request)
        })
        .await,
    ))
}

/// As [`test_sandbox_volume_seal_once`]. The call waits at most `wait_ms` and
/// [`ROWS_CALL_MARGIN`].
pub async fn read_sandbox_volume_rows_once(
    client: &mut NodeManagerGrpcClient,
    request: ReadSandboxVolumeRowsRequest,
    time_left: Duration,
) -> Result<ReadSandboxVolumeRowsResponse, VolumeSealCallError> {
    request.validate()?;
    let limit = Duration::from_millis(u64::from(request.wait_ms)) + ROWS_CALL_MARGIN;
    let time = call_time(time_left, limit)?;
    Ok(rows_reply(
        send_once(request, time, |request| {
            client.read_sandbox_volume_rows(request)
        })
        .await,
    ))
}

/// As [`test_sandbox_volume_seal_once`]: a failed read is never a list with
/// nothing left.
pub async fn list_unstored_sandbox_volumes_once(
    client: &mut NodeManagerGrpcClient,
    request: ListUnstoredSandboxVolumesRequest,
    time_left: Duration,
) -> Result<ListUnstoredSandboxVolumesResponse, VolumeSealCallError> {
    let time = call_time(time_left, MAX_UNSTORED_LIST_CALL_TIME)?;
    Ok(unstored_reply(
        send_once(request, time, |request| {
            client.list_unstored_sandbox_volumes(request)
        })
        .await,
    ))
}

// The client makes UNIMPLEMENTED itself for a reply in an encoding that it did
// not offer, and the node may have done the work. Only that status names the
// encodings that the client takes.
pub(crate) fn no_such_call(status: &Status) -> bool {
    status.code() == Code::Unimplemented && !status.metadata().contains_key("grpc-accept-encoding")
}

// In the four reply rules a node that predates the call has no such call. Every
// other error, a reply with no outcome this build knows, and an answered reply
// that cannot be read whole, may hide work that happened. Volumes come only
// with an answered reply. The boot is what the node sent; an answer that the
// client makes itself has none.
fn test_reply(
    result: Result<Response<TestSandboxVolumeSealResponse>, Status>,
) -> TestSandboxVolumeSealResponse {
    let outcome = match result {
        Ok(reply) => {
            let reply = reply.into_inner();
            match reply.outcome() {
                TestOutcome::Answered if reply.answered().is_some() => return reply,
                TestOutcome::Answered | TestOutcome::Unspecified => TestOutcome::OutcomeUnknown,
                other => other,
            }
        }
        Err(status) if no_such_call(&status) => TestOutcome::Unsupported,
        Err(_) => TestOutcome::OutcomeUnknown,
    };
    TestSandboxVolumeSealResponse {
        outcome: outcome.into(),
        volumes: Vec::new(),
    }
}

fn seal_reply(
    result: Result<Response<SealSandboxVolumesResponse>, Status>,
) -> SealSandboxVolumesResponse {
    let mut node_boot = String::new();
    let outcome = match result {
        Ok(reply) => {
            let reply = reply.into_inner();
            match reply.outcome() {
                SealOutcome::Answered if reply.answered().is_some() => return reply,
                SealOutcome::Answered | SealOutcome::Unspecified => SealOutcome::OutcomeUnknown,
                other => {
                    node_boot = reply.node_boot;
                    other
                }
            }
        }
        Err(status) if no_such_call(&status) => SealOutcome::Unsupported,
        Err(_) => SealOutcome::OutcomeUnknown,
    };
    SealSandboxVolumesResponse {
        outcome: outcome.into(),
        volumes: Vec::new(),
        node_boot,
    }
}

fn rows_reply(
    result: Result<Response<ReadSandboxVolumeRowsResponse>, Status>,
) -> ReadSandboxVolumeRowsResponse {
    let mut node_boot = String::new();
    let outcome = match result {
        Ok(reply) => {
            let reply = reply.into_inner();
            match reply.outcome() {
                RowsOutcome::Answered if reply.answered().is_some() => return reply,
                RowsOutcome::Answered | RowsOutcome::Unspecified => RowsOutcome::OutcomeUnknown,
                other => {
                    node_boot = reply.node_boot;
                    other
                }
            }
        }
        Err(status) if no_such_call(&status) => RowsOutcome::Unsupported,
        Err(_) => RowsOutcome::OutcomeUnknown,
    };
    ReadSandboxVolumeRowsResponse {
        outcome: outcome.into(),
        volumes: Vec::new(),
        node_boot,
    }
}

fn unstored_reply(
    result: Result<Response<ListUnstoredSandboxVolumesResponse>, Status>,
) -> ListUnstoredSandboxVolumesResponse {
    let mut node_boot = String::new();
    let outcome = match result {
        Ok(reply) => {
            let reply = reply.into_inner();
            match reply.outcome() {
                UnstoredOutcome::Answered if reply.is_known() => return reply,
                UnstoredOutcome::Answered | UnstoredOutcome::Unspecified => {
                    UnstoredOutcome::OutcomeUnknown
                }
                other => {
                    node_boot = reply.node_boot;
                    other
                }
            }
        }
        Err(status) if no_such_call(&status) => UnstoredOutcome::Unsupported,
        Err(_) => UnstoredOutcome::OutcomeUnknown,
    };
    ListUnstoredSandboxVolumesResponse {
        outcome: outcome.into(),
        volumes: Vec::new(),
        node_boot,
        unreadable_records: 0,
        complete: false,
    }
}

#[cfg(test)]
mod tests;
