//! Tests of the call that ends a device, on a scripted control port. None
//! needs a ublk device.

use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Waker};

use super::*;
use crate::claim::{ClaimFile, SERVES, lock_byte};
use crate::claim_place::ClaimPlace;
use crate::ctrl::scripted_port::{Reply, ScriptedCtrlPort};

const DEV_ID: u32 = 7;
const OWNER: NonZeroU64 = NonZeroU64::new(0x5ace).unwrap();
const LIMIT: Duration = Duration::from_secs(1);

/// A dead device of [`OWNER`].
fn ours() -> Reply {
    let mut bytes = [0; 64];
    let state = u16::try_from(ublk_sys::UBLK_S_DEV_DEAD).unwrap();
    bytes[4..6].copy_from_slice(&state.to_ne_bytes());
    bytes[12..16].copy_from_slice(&DEV_ID.to_ne_bytes());
    bytes[32..40].copy_from_slice(&OWNER.get().to_ne_bytes());
    Reply::writes(&bytes)
}

/// The step before the stop ends well, and only after the limit: the answer
/// says that no stop went out, with the server alive and with it gone.
#[tokio::test(start_paused = true)]
async fn a_stop_that_the_limit_keeps_back_is_answered_as_not_sent() {
    for serves in [true, false] {
        let only_ours = std::fs::Permissions::from_mode(0o700);
        let mut builder = tempfile::Builder::new();
        let dir = builder.permissions(only_ours).tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("written");
        File::create(&path).unwrap();
        // The files as a server of this volume leaves them.
        let place = ClaimPlace::of(&path, path.parent().unwrap()).unwrap();
        ClaimFile::open(place.path()).unwrap();
        let server = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(lock_path(&path))
            .unwrap();
        place.record_in(&server).unwrap();
        if serves {
            try_lock(&server).unwrap();
            lock_byte(&server, SERVES).unwrap();
        }

        let port = Arc::new(ScriptedCtrlPort::new([ours()]));
        let mut ctrl = UVMUblkCtrlBuilder::new()
            .dev_id(DEV_ID)
            .with_port(Arc::clone(&port), CtrlLimits::new(LIMIT))
            .of_its_own_process();
        let clock = tokio::runtime::Handle::current();
        let mut slow = || {
            let _runtime = clock.enter();
            let mut advance = pin!(tokio::time::advance(LIMIT));
            let _ = advance
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
            Ok(())
        };
        let volume = (path.as_path(), path.parent().unwrap(), OWNER);
        let road = Road::End { server_pid: None };
        let ended = end_with(&mut ctrl, volume, road, &mut slow, LIMIT).await;
        let not_sent = EndDeviceError::NotSent {
            op: CtrlOp::StopDev,
            errno: None,
        };
        assert_eq!(ended, Err(not_sent), "serves: {serves}");
        // The read, and no stop.
        assert_eq!(port.sent().len(), 1);
        let claim = ClaimFile::open(place.path()).unwrap();
        assert!(!claim.is_stop_out().unwrap());
    }
}

/// A live device with recovery whose server is another than the caller's: a
/// successor that serves it gets no stop, also not from a give-up.
#[tokio::test(start_paused = true)]
async fn a_live_successor_is_not_stopped() {
    let only_ours = std::fs::Permissions::from_mode(0o700);
    let mut builder = tempfile::Builder::new();
    let dir = builder.permissions(only_ours).tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("written");
    File::create(&path).unwrap();
    let place = ClaimPlace::of(&path, path.parent().unwrap()).unwrap();
    ClaimFile::open(place.path()).unwrap();
    let server = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(lock_path(&path))
        .unwrap();
    place.record_in(&server).unwrap();
    try_lock(&server).unwrap();
    lock_byte(&server, SERVES).unwrap();

    let known = NonZeroI32::new(41);
    for road in [
        Road::GiveUp { server_pid: known },
        Road::End { server_pid: known },
    ] {
        let mut bytes = [0; 64];
        let state = u16::try_from(ublk_sys::UBLK_S_DEV_LIVE).unwrap();
        bytes[4..6].copy_from_slice(&state.to_ne_bytes());
        bytes[12..16].copy_from_slice(&DEV_ID.to_ne_bytes());
        bytes[16..20].copy_from_slice(&42_i32.to_ne_bytes());
        let flags = u64::from(ublk_sys::UBLK_F_USER_RECOVERY);
        bytes[24..32].copy_from_slice(&flags.to_ne_bytes());
        bytes[32..40].copy_from_slice(&OWNER.get().to_ne_bytes());
        let port = Arc::new(ScriptedCtrlPort::new([Reply::writes(&bytes)]));
        let mut ctrl = UVMUblkCtrlBuilder::new()
            .dev_id(DEV_ID)
            .with_port(Arc::clone(&port), CtrlLimits::new(LIMIT))
            .of_its_own_process();
        let mut stops = 0;
        let mut before_stop = || {
            stops += 1;
            Ok(())
        };
        let volume = (path.as_path(), path.parent().unwrap(), OWNER);
        let ended = end_with(&mut ctrl, volume, road, &mut before_stop, LIMIT).await;
        assert_eq!(stops, 0, "{road:?}: {ended:?}");
        let other = DeviceEnd::OtherServer { dev_id: DEV_ID };
        assert_eq!(ended, Ok(other), "{road:?}");
        assert_eq!(port.sent().len(), 1, "{road:?}");
    }
}

/// A caller in any pid namespace can ask this, and needs no process id.
#[test]
fn a_device_is_served_here_while_a_handle_of_this_process_serves_it() {
    // No other test of this process takes this number.
    let dev_id = 0x000f_fff1;
    assert!(!crate::serves_device(dev_id));
    let served = served::numbers().serve(dev_id).unwrap();
    assert!(crate::serves_device(dev_id));
    drop(served);
    assert!(!crate::serves_device(dev_id));
}
