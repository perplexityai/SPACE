use super::*;

fn held(volume: &str, counter: u64, leaving: bool) -> SlotAnswer {
    SlotAnswer::Held(SlotHolder {
        volume_id: volume.to_owned(),
        counter,
        leaving,
    })
}

impl Volumes {
    /// A reader of the slots, which the guest of this sandbox asks in each
    /// of its calls to mount and to unmount.
    fn asked_reader(&self) -> SlotReader {
        let reader = self.volumes.slot_reader();
        *self.reader.lock().unwrap() = Some(reader.clone());
        reader
    }

    /// What the guest was answered in each call since the last call of this.
    fn answers(&self) -> Vec<(&'static str, SlotAnswer)> {
        std::mem::take(&mut *self.asked.lock().unwrap())
    }
}

#[tokio::test]
async fn the_guest_is_answered_with_what_each_call_for_the_slot_names() {
    let mut sandbox = volumes(2);
    let reader = sandbox.asked_reader();
    assert_eq!(reader.answer(1), SlotAnswer::Empty);

    // The answer says "not leaving" while the call to mount runs.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(3, "data", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
    assert_eq!(sandbox.answers(), [("mount", held("data", 3, false))]);
    assert_eq!(reader.answer(1), held("data", 3, false));
    assert_eq!(reader.answer(0), SlotAnswer::Empty);

    // A detach that the guest fails: the slot stays leaving, under the
    // detach's counter.
    answer(&sandbox.unmounts, &[Answer::Fails]);
    let outcome = sandbox.detach(&detach(5, "data", 3)).await;
    assert_eq!(outcome, VolumeDetachOutcome::UnmountFailed);
    assert_eq!(sandbox.answers(), [("unmount", held("data", 5, true))]);
    assert_eq!(reader.answer(1), held("data", 5, true));

    let outcome = sandbox.detach(&detach(6, "data", 3)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(sandbox.answers(), [("unmount", held("data", 6, true))]);
    assert_eq!(reader.answer(1), SlotAnswer::Empty);
}

#[tokio::test]
async fn a_slot_is_leaving_from_before_the_unmount_that_undoes_a_failed_mount() {
    let mut sandbox = volumes(2);
    let reader = sandbox.asked_reader();
    answer(&sandbox.mounts, &[Answer::Fails]);
    answer(&sandbox.unmounts, &[Answer::Fails]);
    let disk = backend(&sandbox.calls);

    sandbox.attach(&attach(4, "data", 1), disk).await;

    assert_eq!(
        sandbox.answers(),
        [
            ("mount", held("data", 4, false)),
            ("unmount", held("data", 4, true))
        ]
    );
    assert_eq!(reader.answer(1), held("data", 4, true));
}

#[tokio::test]
async fn a_slot_that_is_kept_before_a_call_to_the_guest_is_not_known() {
    let mut sandbox = volumes(2);
    let reader = sandbox.asked_reader();
    // The attach is cut while the guest checks the path.
    answer(&sandbox.checks, &[Answer::Hangs]);
    let disk = backend(&sandbox.calls);
    let request = attach(1, "data", 1);

    let cut = tokio::time::timeout(Duration::from_millis(20), sandbox.attach(&request, disk)).await;

    cut.unwrap_err();
    assert!(sandbox.answers().is_empty());
    assert_eq!(reader.answer(1), SlotAnswer::NotKnown);
    assert_eq!(reader.answer(0), SlotAnswer::Empty);
}

#[tokio::test]
async fn a_slot_that_the_sandbox_does_not_have_is_not_known_and_never_empty() {
    let sandbox = volumes(2);
    let reader = sandbox.asked_reader();

    for slot in [2, 255] {
        assert_eq!(reader.answer(slot), SlotAnswer::NotKnown, "slot {slot}");
    }
}

#[tokio::test]
async fn a_restored_slot_is_not_known_until_the_node_asks_the_guest_to_unmount() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(3, "data", 1), disk).await;

    sandbox.restart(2);

    let reader = sandbox.asked_reader();
    assert_eq!(reader.answer(1), SlotAnswer::NotKnown);
    answer(&sandbox.unmounts, &[Answer::Fails]);
    sandbox.detach(&detach(5, "data", 3)).await;
    assert_eq!(reader.answer(1), held("data", 5, true));
}
