use std::{num::NonZeroI32, path::Path, time::Duration};

use crate::{
    EndAnswer, EndFailure, EndOutcome, EndRequest, Launched, Launcher, request::to_program_limit,
};

/// How long a launcher may overrun the limit before the call stops waiting
/// for it.
const LAUNCHER_GRACE: Duration = Duration::from_millis(200);

/// Ends the device of `request` in a process of its own and says how it went.
///
/// `program` is the program that `launcher` starts; this crate ships it as
/// `ublk-device-end`. The call returns by the limit of `request`, plus a
/// fraction of a second for a launcher that overruns it. A program that is not
/// done by then goes on alone.
///
/// Needs a tokio runtime with its timer on.
pub async fn end_volume_device(
    launcher: &dyn Launcher,
    program: &Path,
    request: EndRequest,
) -> EndAnswer {
    let own_pid = i32::try_from(std::process::id())
        .ok()
        .and_then(NonZeroI32::new);
    if request.server_pid.is_some() && request.server_pid == own_pid {
        return EndAnswer::without_stop(EndOutcome::Failed(EndFailure::ServedByCaller));
    }
    let args = request.to_args(to_program_limit(request.limit));
    let run = launcher.run(program, &args, request.limit);
    let launched = tokio::time::timeout(request.limit.saturating_add(LAUNCHER_GRACE), run).await;
    match launched {
        Ok(Launched::Answered(line)) => {
            EndAnswer::from_line(&line).unwrap_or(EndAnswer::unreported(EndOutcome::NotKnown))
        }
        Ok(Launched::StillRunning) | Err(_) => EndAnswer::unreported(EndOutcome::InProgress),
        Ok(Launched::NotStarted(error)) => {
            EndAnswer::without_stop(EndOutcome::Failed(EndFailure::NotStarted(error.kind())))
        }
    }
}
