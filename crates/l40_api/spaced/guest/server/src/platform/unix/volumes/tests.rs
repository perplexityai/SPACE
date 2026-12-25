use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use pplx_space_guest_process::GuestUserName;

use super::*;

/// Mounts that answer each call with a success and touch nothing.
struct NoMounts;

impl Mounts for NoMounts {
    fn check(
        &self,
        _: &VolumeMountCheck,
        first: &mut dyn FnMut() -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        first()
    }

    fn mount(&self, _: &VolumeMount, _: &dyn SlotHost) -> Result<(), MountError> {
        Ok(())
    }

    fn unmount(&self, _: &VolumeUnmount, _: &dyn SlotHost) -> Result<(), VolumeError> {
        Ok(())
    }
}

fn volumes() -> GuestVolumes {
    GuestVolumes::over(Arc::new(NoMounts))
}

/// The places that no call holds.
fn free_places(volumes: &GuestVolumes) -> usize {
    volumes.calls.available_permits()
}

#[test]
fn a_call_over_the_bound_is_refused_until_a_call_that_runs_gives_its_place_back() {
    let volumes = volumes();
    let mut admitted: Vec<AdmittedCall> = (0..MAX_CONCURRENT_VOLUME_CALLS)
        .map(|_| volumes.admit().expect("a call within the bound"))
        .collect();

    let status = volumes.admit().err().expect("a call over the bound");

    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert!(pplx_space_common_grpc::is_refused_before_start(&status));
    assert!(pplx_space_common_grpc::retry_after(&status).is_some());
    assert_eq!(VolumeFailure::from_status(&status), None);
    assert_eq!(free_places(&volumes), 0);

    admitted.pop();
    assert!(volumes.admit().is_ok(), "a call after one ended");
}

/// The place of a call belongs to its work, not to its caller: a caller that
/// leaves while the work runs does not free the place.
#[tokio::test]
async fn the_place_of_a_call_is_taken_until_its_work_ends_also_when_its_caller_left() {
    let volumes = volumes();
    let call = volumes.admit().expect("a call within the bound");
    let (began, has_begun) = mpsc::channel();
    let (let_go, may_end) = mpsc::channel::<()>();
    let (ended, has_ended) = tokio::sync::oneshot::channel();
    let work = move |_: &dyn Mounts| {
        began.send(()).expect("the test waits for the work");
        // Ends when the test lets it go, or when the test is gone.
        let _ = may_end.recv();
        Ok::<_, VolumeError>(())
    };

    let caller = tokio::spawn(run(
        call,
        SaysItsEnd(Some(ended)),
        VolumeFailure::MountFailed,
        work,
    ));
    tokio::task::spawn_blocking(move || has_begun.recv_timeout(Duration::from_secs(10)))
        .await
        .expect("the wait ended")
        .expect("the work began");
    caller.abort();
    assert!(caller.await.expect_err("the caller left").is_cancelled());
    let while_the_work_runs = free_places(&volumes);
    let_go.send(()).expect("the work waits to be let go");
    // The admission is given back after the place.
    has_ended.await.expect("the work ended");

    assert_eq!(while_the_work_runs, MAX_CONCURRENT_VOLUME_CALLS - 1);
    assert_eq!(free_places(&volumes), MAX_CONCURRENT_VOLUME_CALLS);
}

/// An admission that says when it was given back.
struct SaysItsEnd(Option<tokio::sync::oneshot::Sender<()>>);

impl Drop for SaysItsEnd {
    fn drop(&mut self) {
        if let Some(ended) = self.0.take() {
            // The test may be gone.
            let _ = ended.send(());
        }
    }
}

/// The admission of a call. It says when it was given back.
struct Admission(Arc<AtomicBool>);

impl Drop for Admission {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn volume_work_that_dies_answers_the_failure_of_its_call_and_gives_the_admission_back() {
    let given_back = Arc::new(AtomicBool::new(false));
    let admission = Admission(Arc::clone(&given_back));
    let volumes = volumes();
    let call = volumes.admit().expect("a call within the bound");
    let dies = |_: &dyn Mounts| -> Result<(), VolumeError> { panic!("the volume work dies") };

    let status = run(call, admission, VolumeFailure::UnmountFailed, dies)
        .await
        .expect_err("work that died has no answer");

    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::UnmountFailed)
    );
    assert_eq!(
        status.message(),
        "the volume work stopped before it answered"
    );
    assert!(given_back.load(Ordering::SeqCst));
    assert_eq!(free_places(&volumes), MAX_CONCURRENT_VOLUME_CALLS);
}

fn reason(lookup: Result<(u32, u32), DefaultOperationOwnerError>) -> Option<VolumeFailure> {
    default_owner(lookup)
        .err()
        .map(|Refusal(failure, _, _)| failure)
}

#[test]
fn the_owner_keeps_the_uid_and_the_gid_of_the_lookup_apart() {
    let owner = default_owner(Ok((7, 9))).ok();

    assert_eq!(owner, Some(VolumeOwner { uid: 7, gid: 9 }));
}

#[test]
fn a_lookup_with_no_owner_is_one_of_two_stable_reasons() {
    let missing = GuestUserName::parse("__space_missing_user__").expect("a valid user name");

    assert_eq!(
        reason(Err(DefaultOperationOwnerError::NotFound(missing))),
        Some(VolumeFailure::DefaultUserNotFound)
    );
    assert_eq!(
        reason(Err(DefaultOperationOwnerError::Lookup(
            "no answer".to_owned()
        ))),
        Some(VolumeFailure::MountFailed)
    );
}

/// The runtime gets to the question only after the time of the call has
/// passed. The question has no more time for that.
#[test]
fn a_volume_question_polled_late_ends_at_the_time_of_its_call() {
    let left = Duration::from_secs(1);
    let folder = tempfile::tempdir().expect("a folder");
    let path = folder.path().join("host.sock");
    // Takes the connection and answers nothing.
    let _listener = std::os::unix::net::UnixListener::bind(&path).expect("a silent host");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("a runtime");
    let entered = runtime.enter();
    let service = SpacedGuestService::with_config(
        tokio_util::sync::CancellationToken::new(),
        crate::SpacedGuestServiceConfig {
            host_connector_type: crate::HostConnectorType::Uds(path),
            ..Default::default()
        },
    )
    .expect("guest service");
    let started = tokio::time::Instant::now();
    drop(entered);
    let before = runtime.metrics().num_alive_tasks();
    let host = BridgeSlotHost {
        service,
        runtime: runtime.handle().clone(),
    };
    let (told, answer) = tokio::sync::oneshot::channel();
    let asking = std::thread::spawn(move || {
        let runtime = host.runtime.clone();
        let _entered = runtime.enter();
        let _ = told.send(host.slot(0, Some(left)).is_err());
    });
    // The question is handed to the runtime, which does not run yet.
    while runtime.metrics().num_alive_tasks() == before {
        std::thread::yield_now();
    }

    let ended = runtime.block_on(async {
        tokio::time::advance(left).await;
        assert!(answer.await.expect("an end"), "no host answered");
        started.elapsed()
    });

    assert!(ended < left + left / 2, "ended after {ended:?}");
    asking.join().expect("the asking thread");
}
