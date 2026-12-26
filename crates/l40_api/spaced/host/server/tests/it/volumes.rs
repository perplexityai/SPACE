//! The host hop of a volume call, against a fake guest that writes down each
//! call it takes.

use crate::fixture::HostFixture;
use crate::mock_bridge_guest::{
    MOCK_VOLUME_OWNER, MockBridgeGuest, VolumeCall, start_mock_bridge_guest_with_service,
};
use pplx_space_common_grpc::{is_refused_before_start, refused_before_start, retry_after};
use pplx_space_guest_capability::{GuestCapability, GuestCapabilityUnsupported};
use pplx_space_spaced_guest_protocol::proto::platform::{
    GuestOperation, GuestOs, GuestPlatformDescriptor,
};
use pplx_space_spaced_host_client::SpacedHostClient;
use pplx_space_spaced_host_client::volumes::{
    CheckVolumeMountRequest, MountVolumeRequest, UnmountVolumeRequest, VolumeAccess, VolumeFailure,
    VolumeMountAftermath, VolumeMountEntry,
};
use pplx_space_spaced_host_server::{BridgeGuestConnector, QualifiedGuestAgent};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What a Linux guest says of itself, with the volume operation or without.
fn linux_platform(volume_mount: bool) -> GuestPlatformDescriptor {
    let mut platform = pplx_space_spaced_guest_protocol::platform::GuestPlatform::linux().wire();
    let operation = GuestOperation::VolumeMount as i32;
    platform.operations.retain(|listed| *listed != operation);
    if volume_mount {
        platform.operations.push(operation);
    }
    platform
}

/// What a Windows guest would say of itself if it named the volume operation.
fn windows_platform_with_volume_mount() -> GuestPlatformDescriptor {
    GuestPlatformDescriptor {
        os: GuestOs::Windows as i32,
        operations: vec![
            GuestOperation::Process as i32,
            GuestOperation::VolumeMount as i32,
        ],
        supported_settings: Vec::new(),
    }
}

fn entries() -> Vec<VolumeMountEntry> {
    vec![
        VolumeMountEntry {
            path: "/data".to_owned(),
            subpath: None,
            access: VolumeAccess::Write as i32,
        },
        VolumeMountEntry {
            path: "/srv/cache".to_owned(),
            subpath: Some("cache/v1".to_owned()),
            access: VolumeAccess::Write as i32,
        },
    ]
}

/// The time a caller gives a volume call to wait for its turn.
fn time_left(seconds: i64) -> Option<prost_types::Duration> {
    Some(prost_types::Duration { seconds, nanos: 0 })
}

fn check_request() -> CheckVolumeMountRequest {
    CheckVolumeMountRequest {
        entries: entries(),
        time_left: time_left(5),
    }
}

fn mount_request() -> MountVolumeRequest {
    MountVolumeRequest {
        slot: 3,
        filesystem_uuid: "0f3c9a52-6d1e-4b7a-9c58-2e4d7f1a8b60".to_owned(),
        volume_id: "vol-host-hop".to_owned(),
        vm_run_id: "88888888-0000-4000-8000-000000000001".to_owned(),
        attachment_id: "55555555-0000-4000-8000-000000000001".to_owned(),
        entries: entries(),
        time_left: time_left(20),
    }
}

fn unmount_request() -> UnmountVolumeRequest {
    UnmountVolumeRequest {
        slot: 3,
        volume_id: "vol-host-hop".to_owned(),
        vm_run_id: "88888888-0000-4000-8000-000000000001".to_owned(),
        attachment_id: "55555555-0000-4000-8000-000000000001".to_owned(),
        time_left: time_left(15),
    }
}

struct Hop {
    client: SpacedHostClient,
    calls: Arc<Mutex<Vec<VolumeCall>>>,
    ready_asks: Arc<AtomicUsize>,
    fixture: HostFixture,
    guest: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}

impl Hop {
    /// A host for a Linux image in front of a fake guest that says `platform`
    /// of itself and answers each volume call with `failure`, or with success.
    async fn start(
        platform: Option<GuestPlatformDescriptor>,
        failure: Option<tonic::Status>,
    ) -> Self {
        Self::start_for_image(QualifiedGuestAgent::LinuxV1, platform, failure).await
    }

    async fn start_for_image(
        image: QualifiedGuestAgent,
        platform: Option<GuestPlatformDescriptor>,
        failure: Option<tonic::Status>,
    ) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let socket = directory.path().join("guest.sock");
        let calls = Arc::new(Mutex::new(Vec::new()));
        let ready_asks = Arc::new(AtomicUsize::new(0));
        let guest = start_mock_bridge_guest_with_service(
            socket.clone(),
            MockBridgeGuest {
                platform,
                volume_calls: calls.clone(),
                wait_ready_calls: ready_asks.clone(),
                volume_failure: failure,
                ..MockBridgeGuest::default()
            },
        )
        .await;
        let fixture =
            HostFixture::start_with_policy(BridgeGuestConnector::Uds(socket), image).await;
        let client = fixture.client().await;
        Self {
            client,
            calls,
            ready_asks,
            fixture,
            guest,
            _directory: directory,
        }
    }

    /// The calls the guest took, in the order it took them.
    fn calls(&self) -> Vec<VolumeCall> {
        self.calls.lock().expect("volume calls").clone()
    }

    /// How often the host asked the guest whether it is ready.
    fn ready_asks(&self) -> usize {
        self.ready_asks.load(Ordering::SeqCst)
    }

    async fn stop(self) {
        self.fixture.stop().await;
        self.guest.abort();
    }
}

#[tokio::test]
async fn a_check_a_mount_and_an_unmount_reach_the_guest_unchanged() {
    let hop = Hop::start(Some(linux_platform(true)), None).await;

    let checked = hop
        .client
        .check_volume_mount(check_request())
        .await
        .expect("check");
    assert_eq!(checked.owner, Some(MOCK_VOLUME_OWNER));
    hop.client
        .mount_volume(mount_request())
        .await
        .expect("mount");
    hop.client
        .unmount_volume(unmount_request())
        .await
        .expect("unmount");

    assert_eq!(
        hop.calls(),
        vec![
            VolumeCall::Check(check_request()),
            VolumeCall::Mount(mount_request()),
            VolumeCall::Unmount(unmount_request()),
        ]
    );
    hop.stop().await;
}

#[tokio::test]
async fn a_guest_that_does_not_name_volume_mount_is_refused_before_dispatch() {
    for (case, image, platform) in [
        // No descriptor at all is a guest from before the descriptor.
        ("no descriptor", QualifiedGuestAgent::LinuxV1, None),
        (
            "a Linux guest that does not name it",
            QualifiedGuestAgent::LinuxV1,
            Some(linux_platform(false)),
        ),
        // The guest's word alone is not enough: the image must allow it too.
        (
            "a Windows image whose guest names it",
            QualifiedGuestAgent::WindowsV1,
            Some(windows_platform_with_volume_mount()),
        ),
    ] {
        let hop = Hop::start_for_image(image, platform, None).await;

        for (call, error) in [
            (
                "check",
                hop.client
                    .check_volume_mount(check_request())
                    .await
                    .expect_err("check refused"),
            ),
            (
                "mount",
                hop.client
                    .mount_volume(mount_request())
                    .await
                    .expect_err("mount refused"),
            ),
            (
                "unmount",
                hop.client
                    .unmount_volume(unmount_request())
                    .await
                    .expect_err("unmount refused"),
            ),
        ] {
            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{case}: {call}"
            );
            assert_eq!(
                GuestCapabilityUnsupported::from_status(&error)
                    .map(|unsupported| unsupported.capability),
                Some(GuestCapability::PlatformOperations),
                "{case}: {call}"
            );
            assert_eq!(VolumeFailure::from_status(&error), None, "{case}: {call}");
        }

        assert_eq!(hop.calls(), Vec::new(), "{case}: the guest took a call");
        hop.stop().await;
    }
}

/// A guest from before volumes and a host that knows them: the volume calls
/// are refused, and a call without a volume works before and after them.
#[tokio::test]
async fn a_guest_without_volume_mount_still_takes_the_calls_that_need_no_volume() {
    for (case, platform) in [
        ("no descriptor", None),
        ("a guest that does not name it", Some(linux_platform(false))),
    ] {
        let hop = Hop::start(platform, None).await;

        for turn in ["before", "after"] {
            let stat = hop.client.stat("/tmp/test-file".into()).await;
            let info = stat.expect(case).info.expect("stat info");
            assert_eq!(info.size_bytes, 321, "{case}: {turn} the volume calls");
            if turn == "before" {
                hop.client
                    .mount_volume(mount_request())
                    .await
                    .expect_err("mount refused");
                hop.client
                    .unmount_volume(unmount_request())
                    .await
                    .expect_err("unmount refused");
            }
        }

        assert_eq!(hop.calls(), Vec::new(), "{case}: the guest took a call");
        hop.stop().await;
    }
}

#[tokio::test]
async fn a_refusal_of_the_guest_keeps_its_reason_and_is_not_sent_again() {
    // "Ask again", "the slot holds another volume or attachment" and "in use".
    for failure in [
        VolumeFailure::SlotUnconfirmed,
        VolumeFailure::SlotMismatch,
        VolumeFailure::UnmountBusy,
    ] {
        let hop = Hop::start(Some(linux_platform(true)), Some(failure.status("refused"))).await;

        let answers = [
            hop.client
                .check_volume_mount(check_request())
                .await
                .expect_err("check refused"),
            hop.client
                .mount_volume(mount_request())
                .await
                .expect_err("mount refused"),
            hop.client
                .unmount_volume(unmount_request())
                .await
                .expect_err("unmount refused"),
        ];
        for error in &answers {
            assert_eq!(VolumeFailure::from_status(error), Some(failure));
            assert_eq!(error.message(), "refused");
        }

        assert_eq!(
            hop.calls(),
            vec![
                VolumeCall::Check(check_request()),
                VolumeCall::Mount(mount_request()),
                VolumeCall::Unmount(unmount_request()),
            ],
            "{failure:?}"
        );
        hop.stop().await;
    }
}

#[tokio::test]
async fn a_failed_mount_says_through_the_host_what_it_left_in_the_guest() {
    let aftermath = VolumeMountAftermath {
        path_bound: Some(true),
        undo_complete: Some(false),
    };
    let mut failed = VolumeFailure::MountFailed.status("the mount failed");
    aftermath.write_to(&mut failed);
    let hop = Hop::start(Some(linux_platform(true)), Some(failed)).await;

    let error = hop
        .client
        .mount_volume(mount_request())
        .await
        .expect_err("mount failed");

    assert_eq!(
        VolumeFailure::from_status(&error),
        Some(VolumeFailure::MountFailed)
    );
    assert_eq!(VolumeMountAftermath::from_status(&error), aftermath);
    assert_eq!(hop.calls(), vec![VolumeCall::Mount(mount_request())]);
    hop.stop().await;
}

#[tokio::test]
async fn an_answer_that_is_lost_after_the_guest_took_the_call_is_not_asked_for_again() {
    let hop = Hop::start(
        Some(linux_platform(true)),
        Some(tonic::Status::unavailable("the answer was lost")),
    )
    .await;

    let mount = hop
        .client
        .mount_volume(mount_request())
        .await
        .expect_err("mount answer lost");
    let unmount = hop
        .client
        .unmount_volume(unmount_request())
        .await
        .expect_err("unmount answer lost");

    for error in [&mount, &unmount] {
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert_eq!(VolumeFailure::from_status(error), None);
    }
    assert_eq!(
        hop.calls(),
        vec![
            VolumeCall::Mount(mount_request()),
            VolumeCall::Unmount(unmount_request()),
        ]
    );
    hop.stop().await;
}

/// A guest that runs as many volume calls as it takes refuses the next one
/// before any of its work: `RESOURCE_EXHAUSTED` with the mark of a request
/// that did nothing, a time to wait and no volume reason. The host answers
/// it as it is, so the caller reads that nothing ran and may send the same
/// request again. The host sends nothing again by itself.
#[tokio::test]
async fn a_guest_that_takes_no_more_volume_calls_answers_through_the_host_that_nothing_ran() {
    let wait = Duration::from_secs(1);
    let refused = refused_before_start(
        tonic::Status::resource_exhausted("too many concurrent volume calls"),
        wait,
    );
    let hop = Hop::start(Some(linux_platform(true)), Some(refused)).await;

    let answers = [
        hop.client
            .check_volume_mount(check_request())
            .await
            .expect_err("check refused"),
        hop.client
            .mount_volume(mount_request())
            .await
            .expect_err("mount refused"),
        hop.client
            .unmount_volume(unmount_request())
            .await
            .expect_err("unmount refused"),
    ];
    for error in &answers {
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
        assert_eq!(error.message(), "too many concurrent volume calls");
        assert!(is_refused_before_start(error), "{error:?}");
        assert_eq!(retry_after(error), Some(wait));
        assert_eq!(VolumeFailure::from_status(error), None);
    }

    assert_eq!(
        hop.calls(),
        vec![
            VolumeCall::Check(check_request()),
            VolumeCall::Mount(mount_request()),
            VolumeCall::Unmount(unmount_request()),
        ]
    );
    hop.stop().await;
}

/// A guest that could not start a call within the time its caller gave
/// answers `DEADLINE_EXCEEDED` with the reason that the time ran out and
/// nothing was done. The host answers it as it is and sends nothing again.
#[tokio::test]
async fn a_guest_whose_time_ran_out_answers_through_the_host_that_nothing_was_done() {
    let ran_out = VolumeFailure::DeadlineExceeded.status("the time of the caller ran out");
    let hop = Hop::start(Some(linux_platform(true)), Some(ran_out)).await;

    let answers = [
        hop.client
            .check_volume_mount(check_request())
            .await
            .expect_err("check ran out"),
        hop.client
            .mount_volume(mount_request())
            .await
            .expect_err("mount ran out"),
        hop.client
            .unmount_volume(unmount_request())
            .await
            .expect_err("unmount ran out"),
    ];
    for error in &answers {
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(error.message(), "the time of the caller ran out");
        assert_eq!(
            VolumeFailure::from_status(error),
            Some(VolumeFailure::DeadlineExceeded)
        );
    }

    assert_eq!(
        hop.calls(),
        vec![
            VolumeCall::Check(check_request()),
            VolumeCall::Mount(mount_request()),
            VolumeCall::Unmount(unmount_request()),
        ]
    );
    hop.stop().await;
}

/// The answer that the time ran out has the code that a lost connection
/// gives. With the volume reason it is the answer of a guest that is there:
/// the host keeps what it knows of the guest and does not ask it again
/// whether it is ready. The same code without the reason is read as a guest
/// that may be gone, and the host asks before the next call.
#[tokio::test]
async fn a_guest_whose_time_ran_out_is_not_taken_for_a_lost_guest() {
    for (answer, asks_again) in [
        (
            VolumeFailure::DeadlineExceeded.status("the time of the caller ran out"),
            0,
        ),
        (tonic::Status::deadline_exceeded("no word of the guest"), 1),
    ] {
        let hop = Hop::start(Some(linux_platform(true)), Some(answer)).await;

        hop.client
            .mount_volume(mount_request())
            .await
            .expect_err("the first mount");
        let asked = hop.ready_asks();
        hop.client
            .unmount_volume(unmount_request())
            .await
            .expect_err("the unmount after it");

        assert_eq!(hop.ready_asks(), asked + asks_again);
        assert_eq!(
            hop.calls(),
            vec![
                VolumeCall::Mount(mount_request()),
                VolumeCall::Unmount(unmount_request()),
            ]
        );
        hop.stop().await;
    }
}
