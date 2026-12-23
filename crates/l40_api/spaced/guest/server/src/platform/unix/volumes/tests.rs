use std::sync::atomic::{AtomicBool, Ordering};

use pplx_space_guest_process::GuestUserName;

use super::*;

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
    let dies = || -> Result<(), VolumeError> { panic!("the volume work dies") };

    let status = run(admission, VolumeFailure::UnmountFailed, dies)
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
