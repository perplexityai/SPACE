//! The guest's question of what a disk slot holds, asked of this host on the
//! guest-facing socket and answered by host control.

use crate::bridge_host::{
    BridgeHostFixture, SlotAnswer, VM_RUN_ID, connect_bridge_host, connect_bridge_host_volume_slots,
};
use pplx_space_spaced_guest_protocol::proto::volumes::{
    GetVolumeSlotRequest, GetVolumeSlotResponse, VolumeSlotContent, VolumeSlotState,
};
use pplx_space_spaced_protocol::proto::bridge_host::{
    ActivityState, SetActivityStateRequest as BridgeHostSetActivityStateRequest,
};
use std::time::Duration;
use tokio::time::Instant;
use tonic::{Code, Status};

#[tokio::test]
async fn a_slot_question_gets_the_answer_of_host_control_unchanged() {
    let fixture = BridgeHostFixture::start().await;
    let mut client =
        connect_bridge_host_volume_slots(fixture.bridge_host_socket_path.clone()).await;
    let answers = [
        None,
        Some(VolumeSlotContent {
            volume_id: "volume-a".to_string(),
            attachment_id: "55555555-0000-4000-8000-000000000001".to_string(),
            state: VolumeSlotState::Mountable.into(),
        }),
        Some(VolumeSlotContent {
            volume_id: "volume-b".to_string(),
            attachment_id: "~".repeat(128),
            state: VolumeSlotState::Leaving.into(),
        }),
        // What an answer means is the guest's to decide, also for a state
        // this host does not know.
        Some(VolumeSlotContent {
            volume_id: String::new(),
            attachment_id: String::new(),
            state: 99,
        }),
    ];

    for (slot, content) in (3..).zip(answers) {
        fixture
            .slots
            .answer_with(SlotAnswer::Content(content.clone()));
        let answer = client
            .get(GetVolumeSlotRequest { slot })
            .await
            .expect("host control answered")
            .into_inner();
        let expected = GetVolumeSlotResponse {
            content,
            vm_run_id: VM_RUN_ID.to_string(),
        };
        assert_eq!(answer, expected, "slot {slot}");
    }
    assert_eq!(fixture.slots.asked(), [3, 4, 5, 6]);

    fixture.stop().await;
}

#[tokio::test]
async fn a_failure_of_host_control_reaches_the_guest_as_its_code_alone() {
    let fixture = BridgeHostFixture::start().await;
    let mut client =
        connect_bridge_host_volume_slots(fixture.bridge_host_socket_path.clone()).await;
    let mut failure = Status::failed_precondition("the slot table at /run/inside is locked");
    failure
        .metadata_mut()
        .insert("x-host-control-note", "inside".parse().unwrap());
    fixture.slots.answer_with(SlotAnswer::Fails(failure));

    let error = client
        .get(GetVolumeSlotRequest { slot: 2 })
        .await
        .expect_err("host control failed");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(!error.message().contains("inside"), "{}", error.message());
    assert!(error.metadata().get("x-host-control-note").is_none());
    assert_eq!(fixture.slots.asked(), [2], "the question is not sent again");

    fixture.stop().await;
}

#[tokio::test]
async fn a_slot_question_fails_while_host_control_is_away_and_names_no_socket() {
    let fixture = BridgeHostFixture::start().await;
    let mut client =
        connect_bridge_host_volume_slots(fixture.bridge_host_socket_path.clone()).await;
    fixture.stop_host_control().await;

    let error = client
        .get(GetVolumeSlotRequest { slot: 0 })
        .await
        .expect_err("nothing listens for host control");

    assert_eq!(error.code(), Code::Unavailable);
    assert!(!error.message().contains(".sock"), "{}", error.message());

    fixture.stop().await;
}

#[tokio::test]
async fn a_slot_question_from_outside_the_expected_runtime_is_not_passed_on() {
    let fixture = BridgeHostFixture::start_with_expected_peer(
        pplx_space_spaced_client::ExpectedUdsPeer::new(i32::MAX, u32::MAX),
    )
    .await;
    let mut client =
        connect_bridge_host_volume_slots(fixture.bridge_host_socket_path.clone()).await;

    let error = client
        .get(GetVolumeSlotRequest { slot: 0 })
        .await
        .expect_err("only the registered runtime may ask");

    assert_eq!(error.code(), Code::PermissionDenied);
    assert!(fixture.slots.asked().is_empty());

    fixture.stop().await;
}

/// The clock stands still, so every question comes at one instant: a paused
/// clock does not move by itself while a blocking task is in flight.
#[tokio::test]
async fn slot_questions_have_a_rate_limit_of_their_own() {
    let fixture = BridgeHostFixture::start().await;
    let mut signals = connect_bridge_host(fixture.bridge_host_socket_path.clone()).await;
    let mut client =
        connect_bridge_host_volume_slots(fixture.bridge_host_socket_path.clone()).await;
    tokio::time::pause();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let in_flight = tokio::task::spawn_blocking(move || released.recv());

    let idle = BridgeHostSetActivityStateRequest {
        state: ActivityState::Idle.into(),
    };
    signals
        .set_activity_state(idle)
        .await
        .expect("a signal within its own limit");
    for slot in 0..32 {
        client
            .get(GetVolumeSlotRequest { slot })
            .await
            .expect("a question in the limit");
    }
    let refused = client
        .get(GetVolumeSlotRequest { slot: 32 })
        .await
        .expect_err("a question over the limit");

    assert_eq!(
        (refused.code(), refused.message()),
        (
            Code::ResourceExhausted,
            "guest volume slot question rate limit exceeded"
        )
    );
    assert_eq!(
        fixture.slots.asked().len(),
        32,
        "a refused question does not reach host control"
    );
    signals
        .set_activity_state(idle)
        .await
        .expect("a signal passes while slot questions are refused");

    drop(release);
    let _ = in_flight.await;
    tokio::time::resume();
    fixture.stop().await;
}

#[tokio::test]
async fn a_slot_question_ends_with_its_caller_or_at_its_time_limit() {
    let fixture = BridgeHostFixture::start().await;
    let client = connect_bridge_host_volume_slots(fixture.bridge_host_socket_path.clone()).await;
    fixture.slots.answer_with(SlotAnswer::Never);

    // A caller that leaves: the call to host control is dropped long before
    // the time limit of the question.
    let mut leaving = client.clone();
    let asked = tokio::spawn(async move { leaving.get(GetVolumeSlotRequest { slot: 1 }).await });
    fixture.slots.wait_for_questions(1).await;
    asked.abort();
    fixture.slots.wait_for_a_dropped_question().await;

    // A caller that waits: this host answers at its own time limit, which is
    // under the ten seconds a guest waits. The clock stops once host control
    // holds the question, so the limit passes with no wait.
    let mut waiting = client.clone();
    let mut held = client.clone();
    let asked_at = Instant::now();
    let asked = tokio::spawn(async move { held.get(GetVolumeSlotRequest { slot: 1 }).await });
    fixture.slots.wait_for_questions(2).await;
    tokio::time::pause();
    let error = tokio::time::timeout(Duration::from_secs(10), asked)
        .await
        .expect("this host answers at its time limit")
        .expect("the question did not panic")
        .expect_err("host control never answers");
    let waited = asked_at.elapsed();
    tokio::time::resume();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    assert!(
        (Duration::from_secs(5)..Duration::from_secs(10)).contains(&waited),
        "waited {waited:?}"
    );
    fixture.slots.wait_for_a_dropped_question().await;

    // The next question goes through.
    fixture.slots.answer_with(SlotAnswer::Content(None));
    waiting
        .get(GetVolumeSlotRequest { slot: 1 })
        .await
        .expect("host control answers again");
    assert_eq!(fixture.slots.asked(), [1, 1, 1]);

    fixture.stop().await;
}
