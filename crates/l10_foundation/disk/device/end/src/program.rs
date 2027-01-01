//! The part that runs in the process that ends the device.

use std::{
    ffi::OsString, io::Write, mem::ManuallyDrop, num::NonZeroU64, path::Path, process::ExitCode,
    sync::mpsc::channel, thread, time::Duration,
};

use tokio::time::{Instant, sleep, timeout, timeout_at};

use crate::{
    DeviceCalls, DeviceRead, DeviceState, DeviceTarget, DiskSize, EndAnswer, EndFailure, EndHow,
    EndOutcome, EndRequest, IoStep, NoteFault,
    caller::LAUNCHER_GRACE,
    note::{BOOT_ID, Note, lock_device},
    request::LONGEST_LIMIT,
};

const READ_AGAIN_AFTER: Duration = Duration::from_millis(50);

/// The whole of the program `ublk-device-end`. `args` leaves out the
/// program's own name.
///
/// The device's lock stays held until the process exits, so exit after it.
/// Only Linux has the driver: elsewhere it fails and gives no answer.
#[cfg_attr(
    not(target_os = "linux"),
    expect(
        unused_variables,
        reason = "off Linux there is no ublk device to end, so `args` is unread"
    )
)]
pub fn run_helper(args: impl IntoIterator<Item = OsString>) -> ExitCode {
    #[cfg(target_os = "linux")]
    {
        let calls = crate::driver::UblkDriver::default();
        run_helper_with(args, &calls, Path::new(BOOT_ID), &mut std::io::stdout())
    }
    #[cfg(not(target_os = "linux"))]
    ExitCode::FAILURE
}

/// [`run_helper`] with other calls to the device, another file that holds the
/// id of the running boot, and another place for the answer.
pub fn run_helper_with(
    args: impl IntoIterator<Item = OsString>,
    calls: &dyn DeviceCalls,
    boot_id: &Path,
    out: &mut dyn Write,
) -> ExitCode {
    let args: Vec<OsString> = args.into_iter().collect();
    let answer = answer(&args, calls, boot_id);
    // The caller may be gone. The device and the note are settled by now, so
    // an answer that nobody reads changes nothing.
    let told = out
        .write_all(answer.to_line().as_bytes())
        .and_then(|()| out.flush());
    match told {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => ExitCode::FAILURE,
    }
}

/// The work of the program `ublk-device-end`, for a caller that is itself a
/// process of its own for this one end. The rules of [`run_helper`] hold: the
/// device's lock stays held until the process exits, and a stop that is stuck
/// in the kernel can keep it from exiting. Call it outside any tokio runtime.
#[cfg(target_os = "linux")]
pub fn end_in_this_process(request: &EndRequest) -> EndAnswer {
    let calls = crate::driver::UblkDriver::default();
    settle(request, &calls, Path::new(BOOT_ID))
}

fn failed(step: IoStep, errno: Option<i32>) -> EndAnswer {
    EndAnswer::without_stop(EndOutcome::Failed(EndFailure::Io { step, errno }))
}

fn answer(args: &[OsString], calls: &dyn DeviceCalls, boot_id: &Path) -> EndAnswer {
    match EndRequest::from_args(args) {
        Some(request) => settle(&request, calls, boot_id),
        None => failed(IoStep::Start, None),
    }
}

pub(crate) fn settle(request: &EndRequest, calls: &dyn DeviceCalls, boot_id: &Path) -> EndAnswer {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => return failed(IoStep::Start, error.raw_os_error()),
    };
    let deadline = Instant::now() + request.limit.min(LONGEST_LIMIT);
    let mut note = match set_up(request, boot_id, deadline) {
        Ok(note) => note,
        Err(answer) => return answer,
    };
    note.answer_by(deadline + LAUNCHER_GRACE * 3 / 4);
    let outcome = runtime.block_on(end(request, calls, &mut note, deadline));
    let note = note.settle(outcome);
    EndAnswer {
        outcome: after_kill(request, outcome),
        note,
    }
}

/// Takes the device's lock and reads the note, by `deadline`. Neither an open
/// nor a read can be given a limit, so a thread of its own does both.
fn set_up(request: &EndRequest, boot_id: &Path, deadline: Instant) -> Result<Note, EndAnswer> {
    let (done, ready) = channel();
    let (request, boot_id) = (request.clone(), boot_id.to_path_buf());
    let worker = move || {
        // Never unlocked by hand: a process that cannot exit, because its stop
        // is stuck, must keep others away from the device. That holds too for
        // a lock that comes after nobody waits for it.
        let (_lock, no_lock) = match lock_device(&request.note_dir) {
            Ok(lock) => (Some(ManuallyDrop::new(lock)), None),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                drop(done.send(Err(EndAnswer::without_stop(EndOutcome::InProgress))));
                return;
            }
            // No stop goes out without the lock. The device is still looked
            // at, as it may be gone.
            Err(error) => (
                None,
                Some(NoteFault::NoLock {
                    errno: error.raw_os_error(),
                }),
            ),
        };
        drop(done.send(Ok(Note::open(&request, &boot_id, no_lock))));
    };
    if let Err(error) = thread::Builder::new().spawn(worker) {
        return Err(failed(IoStep::Start, error.raw_os_error()));
    }
    ready
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .unwrap_or_else(|_| Err(failed(IoStep::Start, None)))
}

#[derive(Clone, Copy)]
enum Call {
    End,
    EndAfterStop,
    GiveUp,
}

pub(crate) async fn end(
    request: &EndRequest,
    calls: &dyn DeviceCalls,
    note: &mut Note,
    deadline: Instant,
) -> EndOutcome {
    let outcome = attempt(request, calls, note, deadline).await;
    confirm_kill(request, calls, note, outcome).await
}

/// A kill is asked for only if a read of the device, made for this, shows the
/// server that the caller named.
async fn confirm_kill(
    request: &EndRequest,
    calls: &dyn DeviceCalls,
    note: &Note,
    outcome: EndOutcome,
) -> EndOutcome {
    let without_kill = match outcome {
        EndOutcome::KillServer(_) => EndOutcome::NotKnown,
        EndOutcome::Stuck { kill_server: true } => EndOutcome::Stuck { kill_server: false },
        outcome => return outcome,
    };
    // A call that broke its limit is heard until one grace past the deadline,
    // and the caller waits for two.
    let limit = grace(request) / 2;
    match timeout(limit, calls.read_device(request.dev_id, limit)).await {
        Ok(Ok(DeviceRead::Device {
            owner_tag,
            server_pid,
            state,
            ..
        })) if owner_tag == request.owner_tag.get() => match request.server_pid {
            Some(named) if server_pid > 0 && named.get() == server_pid => outcome,
            // `OtherServer` says that no stop went out.
            Some(_)
                if state == DeviceState::Live
                    && server_pid > 0
                    && !note.stop_sent()
                    && !note.is_from_before() =>
            {
                EndOutcome::OtherServer
            }
            _ => without_kill,
        },
        _ => without_kill,
    }
}

async fn attempt(
    request: &EndRequest,
    calls: &dyn DeviceCalls,
    note: &mut Note,
    deadline: Instant,
) -> EndOutcome {
    let device = DeviceTarget {
        write_file: request.write_file.clone(),
        claim_dir: request.claim_dir.clone(),
        dev_id: request.dev_id,
        owner_tag: request.owner_tag,
        server_pid: request.server_pid,
    };
    if let Some(outcome) = wait_until_ready(request, calls, deadline, note).await {
        return outcome;
    }
    if note.is_from_before() {
        limited(Call::EndAfterStop, request, calls, &device, deadline, note).await
    } else {
        match limited(Call::End, request, calls, &device, deadline, note).await {
            EndOutcome::WaitsForRecovery if request.how == EndHow::GiveUp => {
                limited(Call::GiveUp, request, calls, &device, deadline, note).await
            }
            outcome => outcome,
        }
    }
}

/// The answer for a device with `owner_tag`, if it is not the one to end.
fn other_owner(request: &EndRequest, owner_tag: u64) -> Option<EndOutcome> {
    match NonZeroU64::new(owner_tag) {
        None => Some(EndOutcome::Failed(EndFailure::TagUnreadable)),
        Some(owner_tag) if owner_tag == request.owner_tag => None,
        Some(owner_tag) => Some(EndOutcome::OtherOwner {
            dev_id: request.dev_id,
            owner_tag,
        }),
    }
}

/// Runs one call that can send a stop. The call has its own limit; this one
/// is for a call that breaks it.
async fn limited(
    which: Call,
    request: &EndRequest,
    calls: &dyn DeviceCalls,
    device: &DeviceTarget,
    deadline: Instant,
    note: &mut Note,
) -> EndOutcome {
    let left = deadline.saturating_duration_since(Instant::now());
    let mut before_stop = || note.before_stop(deadline);
    let call = match which {
        Call::End => calls.end_device(device, &mut before_stop, left),
        Call::EndAfterStop => calls.end_device_after_stop(device, &mut before_stop, left),
        Call::GiveUp => calls.give_up_device(device, &mut before_stop, left),
    };
    match timeout_at(deadline + grace(request), call).await {
        Ok(outcome) => outcome,
        Err(_) if note.stop_sent() => EndOutcome::Stuck {
            kill_server: request.server_pid.is_some(),
        },
        Err(_) => EndOutcome::NotKnown,
    }
}

/// Reads until a call that ends the device may run. Returns the answer if that
/// moment does not come.
///
/// No such call runs for a device with another tag: while the server of this
/// volume lives, it could ask to kill that server.
///
/// With no note, a live device with a size of 0 is one whose stop has already
/// begun, so a second stop would block behind it. A size that could not be
/// read may be 0. With a note, the call itself waits for that stop.
async fn wait_until_ready(
    request: &EndRequest,
    calls: &dyn DeviceCalls,
    deadline: Instant,
    note: &Note,
) -> Option<EndOutcome> {
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let read = calls.read_device(request.dev_id, left);
        let read = timeout_at(deadline + grace(request), read).await;
        let not_yet = match read {
            Ok(Err(failure)) => return Some(EndOutcome::Failed(failure)),
            Err(_) | Ok(Ok(DeviceRead::NotKnown)) => EndOutcome::NotKnown,
            Ok(Ok(DeviceRead::NoDevice)) => return None,
            Ok(Ok(DeviceRead::Device { owner_tag, .. }))
                if owner_tag != request.owner_tag.get() =>
            {
                return other_owner(request, owner_tag);
            }
            Ok(Ok(DeviceRead::Device { .. })) if note.is_from_before() => return None,
            Ok(Ok(DeviceRead::Device {
                state: DeviceState::Live,
                disk,
                ..
            })) => match disk {
                DiskSize::Sectors(0) => EndOutcome::Stuck {
                    kill_server: request.server_pid.is_some(),
                },
                DiskSize::NotRead => EndOutcome::NotKnown,
                DiskSize::Sectors(_) => return None,
            },
            Ok(Ok(DeviceRead::Device { .. })) => return None,
        };
        if Instant::now() + READ_AGAIN_AFTER >= deadline {
            return Some(not_yet);
        }
        sleep(READ_AGAIN_AFTER).await;
    }
}

/// How far past the deadline a call that broke its limit is still heard. It
/// is counted from the deadline, so that calls do not add up, and leaves the
/// caller, who waits [`LAUNCHER_GRACE`] past a longer limit, time to hear the
/// answer.
fn grace(request: &EndRequest) -> Duration {
    (request.limit / 6).min(LAUNCHER_GRACE / 2)
}

/// The caller kills the server once. After that, an answer must not ask for it
/// again: what still holds the device is then not known.
fn after_kill(request: &EndRequest, outcome: EndOutcome) -> EndOutcome {
    match outcome {
        outcome if !request.after_kill => outcome,
        EndOutcome::KillServer(_) => EndOutcome::NotKnown,
        EndOutcome::Stuck { .. } => EndOutcome::Stuck { kill_server: false },
        outcome => outcome,
    }
}
