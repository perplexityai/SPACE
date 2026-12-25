//! The guest's question of what a disk slot holds, asked of this host on the
//! guest-facing socket and answered by host control.

use crate::bridge_host::{
    BridgeHostFixture, SlotAnswer, connect_bridge_host, connect_bridge_host_volume_slots,
};
use pplx_space_spaced_guest_protocol::proto::volumes::{
    GetVolumeSlotRequest, GetVolumeSlotResponse, VolumeSlotContent, VolumeSlotState,
};
use pplx_space_spaced_protocol::proto::bridge_host::{
    ActivityState, SetActivityStateRequest as BridgeHostSetActivityStateRequest,
};
use std::time::Duration;
use tokio::task::JoinSet;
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
            counter: 7,
            state: VolumeSlotState::Mountable.into(),
        }),
        Some(VolumeSlotContent {
            volume_id: "volume-b".to_string(),
            counter: u64::MAX,
            state: VolumeSlotState::Leaving.into(),
        }),
        // What an answer means is the guest's to decide, also for a state
        // this host does not know.
        Some(VolumeSlotContent {
            volume_id: String::new(),
            counter: 0,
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
        assert_eq!(answer, GetVolumeSlotResponse { content }, "slot {slot}");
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

/// How many of each burst is over its limit depends on how fast they arrive,
/// so only that some are is asserted. The exact bounds have tests with given
/// instants.
#[tokio::test]
async fn slot_questions_have_a_rate_limit_of_their_own() {
    let fixture = BridgeHostFixture::start().await;
    let signals = connect_bridge_host(fixture.bridge_host_socket_path.clone()).await;
    let client = connect_bridge_host_volume_slots(fixture.bridge_host_socket_path.clone()).await;

    let mut burst = JoinSet::new();
    for _ in 0..64 {
        let mut signals = signals.clone();
        burst.spawn(async move {
            let idle = BridgeHostSetActivityStateRequest {
                state: ActivityState::Idle.into(),
            };
            signals.set_activity_state(idle).await.map(drop)
        });
    }
    assert_some_refused(burst.join_all().await, "guest signal rate limit exceeded");

    client
        .clone()
        .get(GetVolumeSlotRequest { slot: 0 })
        .await
        .expect("a question passes while signals are refused");

    let mut burst = JoinSet::new();
    for slot in 1..129 {
        let mut client = client.clone();
        burst.spawn(async move { client.get(GetVolumeSlotRequest { slot }).await.map(drop) });
    }
    let answers = burst.join_all().await;
    let taken = answers.iter().filter(|answer| answer.is_ok()).count();
    assert_some_refused(answers, "guest volume slot question rate limit exceeded");
    assert_eq!(
        fixture.slots.asked().len(),
        1 + taken,
        "a refused question does not reach host control"
    );

    fixture.stop().await;
}

fn assert_some_refused(answers: Vec<Result<(), Status>>, message: &str) {
    let mut refused = answers.into_iter().filter_map(Result::err).peekable();
    assert!(refused.peek().is_some(), "none was refused: {message}");
    for status in refused {
        assert_eq!(
            (status.code(), status.message()),
            (Code::ResourceExhausted, message)
        );
    }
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
