//! The calls of [`DeviceCalls`] over the ublk driver.

use std::{
    cell::OnceCell,
    io::{Write, stderr},
    time::{Duration, Instant},
};

use pplx_space_ublk_transport as ublk;
use ublk::{CtrlRing, DeviceEnd, EndDeviceError};

use crate::{
    BeforeStop, DeviceCall, DeviceCalls, DeviceRead, DeviceState, DeviceTarget, DiskSize,
    EndFailure, EndOutcome, IoStep, KillReason,
};

#[derive(Default)]
pub(crate) struct UblkDriver {
    /// One ring for all calls, because each has a thread of its own.
    ring: OnceCell<CtrlRing>,
}

impl UblkDriver {
    /// The ring, and what is left of `limit` when it is there.
    fn ring(&self, limit: Duration) -> Result<(CtrlRing, Duration), EndFailure> {
        let start = Instant::now();
        let ring = match self.ring.get() {
            Some(ring) => ring.clone(),
            None => {
                let ring = CtrlRing::new(limit).map_err(|error| EndFailure::Io {
                    step: IoStep::Device,
                    errno: error.raw_os_error(),
                })?;
                self.ring.get_or_init(|| ring).clone()
            }
        };
        Ok((ring, limit.saturating_sub(start.elapsed())))
    }
}

impl DeviceCalls for UblkDriver {
    fn read_device(
        &self,
        dev_id: u32,
        limit: Duration,
    ) -> DeviceCall<'_, Result<DeviceRead, EndFailure>> {
        Box::pin(async move {
            let (ring, limit) = self.ring(limit)?;
            let read = ublk::read_device(ring, dev_id, limit).await;
            read.map(to_read).map_err(|error| to_failure(&error))
        })
    }

    fn end_device<'a>(
        &'a self,
        device: &'a DeviceTarget,
        before_stop: BeforeStop<'a>,
        limit: Duration,
    ) -> DeviceCall<'a, EndOutcome> {
        Box::pin(async move {
            let (ring, limit) = match self.ring(limit) {
                Ok(ring) => ring,
                Err(failure) => return EndOutcome::Failed(failure),
            };
            to_outcome(
                ublk::end_device(
                    ring,
                    &device.write_file,
                    &device.claim_dir,
                    device.dev_id,
                    device.owner_tag,
                    device.server_pid,
                    before_stop,
                    limit,
                )
                .await,
            )
        })
    }

    fn end_device_after_stop<'a>(
        &'a self,
        device: &'a DeviceTarget,
        before_stop: BeforeStop<'a>,
        limit: Duration,
    ) -> DeviceCall<'a, EndOutcome> {
        Box::pin(async move {
            let (ring, limit) = match self.ring(limit) {
                Ok(ring) => ring,
                Err(failure) => return EndOutcome::Failed(failure),
            };
            to_outcome(
                ublk::end_device_after_stop(
                    ring,
                    &device.write_file,
                    &device.claim_dir,
                    device.dev_id,
                    device.owner_tag,
                    before_stop,
                    limit,
                )
                .await,
            )
        })
    }

    fn give_up_device<'a>(
        &'a self,
        device: &'a DeviceTarget,
        before_stop: BeforeStop<'a>,
        limit: Duration,
    ) -> DeviceCall<'a, EndOutcome> {
        Box::pin(async move {
            let (ring, limit) = match self.ring(limit) {
                Ok(ring) => ring,
                Err(failure) => return EndOutcome::Failed(failure),
            };
            to_outcome(
                ublk::give_up_device(
                    ring,
                    &device.write_file,
                    &device.claim_dir,
                    device.dev_id,
                    device.owner_tag,
                    device.server_pid,
                    before_stop,
                    limit,
                )
                .await,
            )
        })
    }
}

fn to_read(read: ublk::DeviceRead) -> DeviceRead {
    match read {
        ublk::DeviceRead::NoDevice => DeviceRead::NoDevice,
        ublk::DeviceRead::NotKnown => DeviceRead::NotKnown,
        ublk::DeviceRead::Device {
            owner_tag,
            server_pid,
            state,
            disk,
        } => DeviceRead::Device {
            owner_tag,
            server_pid,
            state: match state {
                ublk::DeviceState::Dead => DeviceState::Dead,
                ublk::DeviceState::Live => DeviceState::Live,
                ublk::DeviceState::Quiesced => DeviceState::Quiesced,
                ublk::DeviceState::FailIo => DeviceState::FailIo,
                ublk::DeviceState::Other(state) => DeviceState::Other(state),
            },
            disk: match disk {
                ublk::DiskSize::Sectors(sectors) => DiskSize::Sectors(sectors),
                ublk::DiskSize::NotRead { .. } => DiskSize::NotRead,
            },
        },
    }
}

fn to_outcome(end: Result<DeviceEnd, EndDeviceError>) -> EndOutcome {
    match end {
        Ok(DeviceEnd::Gone) => EndOutcome::Gone,
        Ok(DeviceEnd::GoneUnlocked) => EndOutcome::GoneUnlocked,
        Ok(DeviceEnd::OtherOwner { dev_id, owner_tag }) => {
            EndOutcome::OtherOwner { dev_id, owner_tag }
        }
        Ok(DeviceEnd::StoppedNotFreed) => EndOutcome::StoppedNotFreed,
        Ok(DeviceEnd::KillServer(ublk::KillReason::FailureTold)) => {
            EndOutcome::KillServer(KillReason::FailureTold)
        }
        Ok(DeviceEnd::KillServer(ublk::KillReason::ServerLives)) => {
            EndOutcome::KillServer(KillReason::ServerLives)
        }
        Ok(DeviceEnd::Stuck { kill_server, .. }) => EndOutcome::Stuck { kill_server },
        Ok(DeviceEnd::WaitsForRecovery { .. }) => EndOutcome::WaitsForRecovery,
        Ok(DeviceEnd::Busy) => EndOutcome::Busy,
        Ok(DeviceEnd::OtherServer { .. }) => EndOutcome::OtherServer,
        Ok(DeviceEnd::NotKnown) => EndOutcome::NotKnown,
        Err(error) => EndOutcome::Failed(to_failure(&error)),
    }
}

fn stop_not_sent(errno: Option<i32>) -> EndFailure {
    EndFailure::Io {
        step: IoStep::Stop,
        errno,
    }
}

fn to_failure(error: &EndDeviceError) -> EndFailure {
    use EndDeviceError as E;
    // The answer has no room for the path or the command. Nobody has to read
    // this line, so a write that fails changes nothing.
    drop(writeln!(stderr(), "{error}"));
    let errno = match error {
        E::NoOwnerTag { .. } => return EndFailure::TagUnreadable,
        E::NoServerLockFile { .. } => return EndFailure::NoServerLock,
        E::ClaimDir { errno, .. } => return EndFailure::ClaimDir { errno: *errno },
        E::ClaimElsewhere { .. } => return EndFailure::ClaimElsewhere,
        E::ClaimMissing { .. } => return EndFailure::ClaimMissing,
        E::NoClaimRecord { .. } => return EndFailure::NoClaimRecord,
        E::BeforeStop { errno } => return stop_not_sent(Some(*errno)),
        E::NotSent {
            op: ublk::CtrlOp::StopDev,
            errno,
        } => return stop_not_sent(*errno),
        // Only the driver's own answer to a stop that was sent gives this one.
        E::Refused {
            op: ublk::CtrlOp::StopDev,
            errno,
        } => {
            return EndFailure::Io {
                step: IoStep::StopRefused,
                errno: Some(*errno),
            };
        }
        E::WriteFile { errno, .. } | E::ServerLockFile { errno, .. } => {
            return EndFailure::ServerLockFile { errno: *errno };
        }
        E::ControlOpen { errno, .. } | E::Claim { errno, .. } | E::Refused { errno, .. } => {
            Some(*errno)
        }
        E::NotSent { errno, .. } => *errno,
        E::Replaced { .. }
        | E::ClaimDamaged { .. }
        | E::ServedHere { .. }
        | E::NoAsyncDelete { .. } => None,
    };
    EndFailure::Io {
        step: IoStep::Device,
        errno,
    }
}
