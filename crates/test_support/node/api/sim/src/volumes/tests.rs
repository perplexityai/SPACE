use pplx_space_node_api_client::proto::AttachMount;
use std::time::Duration;

use futures_util::FutureExt;
use pplx_space_node_api_client::AttachFailureReason;
use pplx_space_node_api_client::connected::{RuntimeClient, node_api_endpoint};
use pplx_space_node_api_client::proto::worker_api_server::WorkerApi;
use pplx_space_node_mgr_client::proto::VolumeLayer;
use pplx_space_sbx_mgr_client::proto as sbx;
use tonic::{Code, Request};

use super::*;
use crate::state::{SandboxRecord, status};
use crate::worker::SimWorkerApiService;
use AttachOutcome as A;
use DetachOutcome as D;
use SimVolumeFault as Fault;

const VOLUME_1: &str = "00000000-0000-4000-8000-000000000001";
const VOLUME_2: &str = "00000000-0000-4000-8000-000000000002";

const fn steps(
    device_attaches: u32,
    mounts: u32,
    unmounts: u32,
    device_detaches: u32,
) -> SimVolumeSteps {
    SimVolumeSteps {
        device_attaches,
        mounts,
        unmounts,
        device_detaches,
    }
}

/// A worker with two slots per sandbox and the running sandboxes `sbx-a` and
/// `sbx-b`.
async fn worker() -> (tempfile::TempDir, SimWorkerApiService, SimState) {
    let dir = tempfile::tempdir().unwrap();
    let state = SimState::new(
        dir.path().to_path_buf(),
        dir.path().to_path_buf(),
        "node-a".into(),
    );
    state.set_volume_slots_per_sandbox(2).await;
    for sandbox_id in ["sbx-a", "sbx-b"] {
        add_running(&state, sandbox_id).await;
    }
    (dir, SimWorkerApiService::new(state.clone()), state)
}

async fn add_running(state: &SimState, sandbox_id: &str) {
    let record = SandboxRecord::new_creating(
        sandbox_id.into(),
        "template".into(),
        "firecracker".into(),
        "user".into(),
        None,
        false,
    );
    state.insert_new(record).await.unwrap();
    state.set_status(sandbox_id, status::RUNNING).await.unwrap();
}

fn attach_request(operation_id: &str, volume_id: &str, slot: u32) -> AttachVolumeRequest {
    AttachVolumeRequest {
        operation_id: operation_id.into(),
        sandbox_id: "sbx-a".into(),
        volume_id: volume_id.into(),
        slot,
        filesystem_uuid: String::new(),
        attachment_id: "55555555-0000-4000-8000-000000000001".into(),
        fencing_token: 7,
        activation_attempt_id: "66666666-0000-4000-8000-000000000001".into(),
        layers: Vec::new(),
        size_limit_mib: 1024,
        owner_uid: None,
        owner_gid: None,
        first_file: true,
        vm_run_id: "88888888-0000-4000-8000-000000000001".into(),
        mounts: vec![AttachMount {
            mount_id: "77777777-0000-4000-8000-000000000001".into(),
            path: format!("/data/{slot}"),
            access: VolumeAccess::Write.into(),
            subpath: None,
        }],
        ..Default::default()
    }
}

fn detach_request(operation_id: &str, volume_id: &str, attach: &str) -> DetachVolumeRequest {
    DetachVolumeRequest {
        operation_id: operation_id.into(),
        sandbox_id: "sbx-a".into(),
        volume_id: volume_id.into(),
        attach_operation_id: attach.into(),
        attachment_id: "55555555-0000-4000-8000-000000000001".into(),
        mount_ids: Vec::new(),
        all_mounts: true,
        activation_attempt_id: "66666666-0000-4000-8000-000000000001".into(),
        vm_run_id: "88888888-0000-4000-8000-000000000001".into(),
    }
}

async fn attach(svc: &SimWorkerApiService, request: AttachVolumeRequest) -> AttachVolumeResponse {
    let reply = svc.attach_volume(Request::new(request)).await;
    reply.expect("the attach call answers").into_inner()
}

async fn detach(svc: &SimWorkerApiService, request: DetachVolumeRequest) -> DetachVolumeResponse {
    let reply = svc.detach_volume(Request::new(request)).await;
    reply.expect("the detach call answers").into_inner()
}

#[tokio::test]
async fn attach_fills_the_named_slot_and_detach_frees_it() {
    let (_dir, svc, state) = worker().await;

    let mut request = attach_request("op-1", VOLUME_1, 1);
    request.mounts[0].subpath = Some("nested/dir".into());
    // A file system is named only for a volume that has a saved layer.
    request.filesystem_uuid = "11111111-0000-4000-8000-000000000001".into();
    request.first_file = false;
    request.layers = vec![VolumeLayer {
        layer_id: "22222222-0000-4000-8000-000000000001".into(),
        origin_volume_id: VOLUME_1.into(),
        parent_layer_id: String::new(),
        size_bytes: 4096,
        content_sha256: "ab".repeat(32),
        source_node_id: "33333333-0000-4000-8000-000000000001".into(),
        in_s3: true,
        s3_bucket: "bucket".into(),
        s3_key: "key".into(),
    }];
    let reply = attach(&svc, request.clone()).await;
    assert_eq!(reply.outcome(), A::Attached);
    assert_eq!(reply.cleanup, None);
    assert_eq!(
        state.volume_slots("sbx-a").await,
        vec![SimVolumeSlot {
            slot: 1,
            volume_id: VOLUME_1.into(),
            attach_operation_id: "op-1".into(),
            path: "/data/1".into(),
            subpath: Some("nested/dir".into()),
            filesystem_uuid: request.filesystem_uuid,
            access: VolumeAccess::Write,
            mounted: true,
        }]
    );
    assert_eq!(state.volume_steps().await, steps(1, 1, 0, 0));

    // A second volume goes into the other slot of the same sandbox.
    let second = attach(&svc, attach_request("op-2", VOLUME_2, 0)).await;
    assert_eq!(second.outcome(), A::Attached);
    assert_eq!(state.volume_slots("sbx-a").await.len(), 2);

    let reply = detach(&svc, detach_request("op-3", VOLUME_1, "op-1")).await;
    assert_eq!(reply.outcome(), D::Detached);
    assert_eq!(reply.cleanup, evidence(true, false));
    assert!(reply.disconnected());
    let left = state.volume_slots("sbx-a").await;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].volume_id, VOLUME_2);
    assert_eq!(state.volume_steps().await, steps(2, 2, 1, 1));

    // The freed slot and the freed volume can be used again.
    let again = attach(&svc, attach_request("op-4", VOLUME_1, 1)).await;
    assert_eq!(again.outcome(), A::Attached);
}

#[tokio::test]
async fn read_access_is_kept_and_a_read_only_disk_refuses_write() {
    let (_dir, svc, state) = worker().await;
    state.set_volume_read_only(VOLUME_1).await;

    let write = attach(&svc, attach_request("op-1", VOLUME_1, 0)).await;
    assert_eq!(write.outcome(), A::ReadOnly);
    assert!(write.safe_to_reuse());
    assert_eq!(state.volume_slots("sbx-a").await, vec![]);
    assert_eq!(state.volume_steps().await, steps(0, 0, 0, 0));

    let mut read = attach_request("op-2", VOLUME_1, 0);
    read.mounts[0].access = VolumeAccess::Read.into();
    assert_eq!(attach(&svc, read).await.outcome(), A::Attached);
    assert_eq!(
        state.volume_slots("sbx-a").await[0].access,
        VolumeAccess::Read
    );

    // READ is also kept for a disk that could take writes.
    let mut read = attach_request("op-3", VOLUME_2, 1);
    read.mounts[0].access = VolumeAccess::Read.into();
    assert_eq!(attach(&svc, read).await.outcome(), A::Attached);
    assert_eq!(
        state.volume_slots("sbx-a").await[1].access,
        VolumeAccess::Read
    );
}

#[tokio::test]
async fn each_refusal_takes_no_step_and_changes_no_slot() {
    let (_dir, svc, state) = worker().await;
    assert_eq!(
        attach(&svc, attach_request("held", VOLUME_1, 0))
            .await
            .outcome(),
        A::Attached
    );
    state.set_status("sbx-b", status::PAUSED).await.unwrap();
    let before = (
        state.volume_slots("sbx-a").await,
        state.volume_steps().await,
    );

    // Each row changes one thing in a request that would be accepted:
    // volume 2 into the free slot 1 of the running sandbox `sbx-a`.
    let good = attach_request("op", VOLUME_2, 1);
    type Change = fn(&mut AttachVolumeRequest);
    let rows: [(&str, Change, A, bool); 6] = [
        (
            "paused",
            |r| r.sandbox_id = "sbx-b".into(),
            A::SandboxNotRunning,
            true,
        ),
        (
            "absent",
            |r| r.sandbox_id = "sbx-none".into(),
            A::SandboxNotRunning,
            true,
        ),
        ("no such slot", |r| r.slot = 2, A::SlotOutOfRange, true),
        ("slot taken", |r| r.slot = 0, A::SlotTaken, true),
        (
            "same sandbox",
            |r| r.volume_id = VOLUME_1.into(),
            A::VolumeAlreadyAttached,
            false,
        ),
        (
            "other sandbox",
            |r| {
                r.volume_id = VOLUME_1.into();
                r.sandbox_id = "sbx-b".into();
            },
            A::VolumeAlreadyAttached,
            false,
        ),
    ];
    for (name, change, outcome, reusable) in rows {
        let mut request = good.clone();
        request.operation_id = format!("op-{name}");
        change(&mut request);
        let reply = attach(&svc, request).await;
        assert_eq!(reply.outcome(), outcome, "{name}");
        assert_eq!(reply.failure_reason(), None, "{name}");
        assert_eq!(reply.safe_to_reuse(), reusable, "{name}");
        let after = (
            state.volume_slots("sbx-a").await,
            state.volume_steps().await,
        );
        assert_eq!(after, before, "{name}");
        assert_eq!(state.volume_slots("sbx-b").await, vec![], "{name}");
    }

    state.fail_next_volume_step(Fault::PathNotEmpty).await;
    let reply = attach(&svc, good.clone()).await;
    assert_eq!(reply.outcome(), A::PathNotEmpty);
    assert!(reply.safe_to_reuse());
    let after = (
        state.volume_slots("sbx-a").await,
        state.volume_steps().await,
    );
    assert_eq!(after, before);

    // The unchanged request is accepted, so each row was refused for its one
    // change and the fault was used up by one call.
    let accepted = AttachVolumeRequest {
        operation_id: "op-good".into(),
        ..good
    };
    assert_eq!(attach(&svc, accepted).await.outcome(), A::Attached);
}

#[tokio::test]
async fn an_attach_that_sets_an_unread_field_is_refused_by_name() {
    let (_dir, svc, state) = worker().await;
    let mut new_file = attach_request("op-1", VOLUME_1, 0);
    new_file.write_start = 1;
    let mut go_on = attach_request("op-2", VOLUME_1, 0);
    go_on.go_on_from_attachment_id = vec!["55555555-0000-4000-8000-000000000002".into()];
    let mut discard = attach_request("op-3", VOLUME_1, 0);
    discard.discard_unsaved_writes = true;
    for (request, field) in [
        (new_file, "write_start"),
        (go_on, "go_on_from_attachment_id"),
        (discard, "discard_unsaved_writes"),
    ] {
        let refused = svc.attach_volume(Request::new(request)).await;
        let refused = refused.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unimplemented);
        assert_eq!(
            refused.message(),
            format!("AttachVolume.{field} is not read yet")
        );
    }
    assert_eq!(state.volume_slots("sbx-a").await, vec![]);
}

#[tokio::test]
async fn a_worker_without_slots_refuses_every_attach() {
    let (_dir, svc, state) = worker().await;
    state.set_volume_slots_per_sandbox(0).await;

    let reply = attach(&svc, attach_request("op-1", VOLUME_1, 0)).await;
    assert_eq!(reply.outcome(), A::LiveAttachUnsupported);
    assert!(reply.safe_to_reuse());
    assert_eq!(state.volume_slots("sbx-a").await, vec![]);
    assert_eq!(state.volume_steps().await, steps(0, 0, 0, 0));
}

#[tokio::test]
async fn a_failed_attach_says_what_it_left_behind() {
    let (_dir, svc, state) = worker().await;

    // The disk never reached the slot: proof that the volume is unused.
    state.fail_next_volume_step(Fault::DeviceAttach).await;
    let reply = attach(&svc, attach_request("op-1", VOLUME_1, 0)).await;
    assert_eq!(reply.outcome(), A::DeviceAttachFailed);
    assert_eq!(
        reply.failure_reason(),
        Some(AttachFailureReason::DeviceAttachFailed)
    );
    assert!(reply.safe_to_reuse());
    assert_eq!(state.volume_slots("sbx-a").await, vec![]);
    assert_eq!(state.volume_steps().await, steps(1, 0, 0, 0));

    // The mount failed and the disk was taken out again: the slot is free,
    // but the guest saw the disk, so the volume is not proven unused.
    state.fail_next_volume_step(Fault::Mount).await;
    let reply = attach(&svc, attach_request("op-2", VOLUME_1, 0)).await;
    assert_eq!(reply.outcome(), A::MountFailed);
    assert_eq!(
        reply.failure_reason(),
        Some(AttachFailureReason::MountFailed)
    );
    assert_eq!(reply.cleanup, evidence(true, false));
    assert!(!reply.safe_to_reuse());
    assert_eq!(state.volume_slots("sbx-a").await, vec![]);
    assert_eq!(state.volume_steps().await, steps(2, 1, 0, 1));

    // The mount failed and the disk could not be taken out: it keeps its
    // slot, not mounted, until a detach succeeds. That detach has nothing to
    // unmount.
    state
        .fail_next_volume_step(Fault::MountAndDeviceDetach)
        .await;
    let reply = attach(&svc, attach_request("op-3", VOLUME_1, 0)).await;
    assert_eq!(reply.outcome(), A::MountFailed);
    assert_eq!(reply.cleanup, evidence(false, false));
    assert!(!reply.safe_to_reuse());
    let held = state.volume_slots("sbx-a").await;
    assert_eq!((held.len(), held[0].slot, held[0].mounted), (1, 0, false));
    assert_eq!(state.volume_steps().await, steps(3, 2, 0, 2));
    let retry = attach(&svc, attach_request("op-4", VOLUME_1, 1)).await;
    assert_eq!(retry.outcome(), A::VolumeAlreadyAttached);

    let reply = detach(&svc, detach_request("op-5", VOLUME_1, "op-3")).await;
    assert_eq!(reply.outcome(), D::Detached);
    assert_eq!(state.volume_slots("sbx-a").await, vec![]);
    assert_eq!(state.volume_steps().await, steps(3, 2, 0, 3));
}

#[tokio::test]
async fn a_repeated_operation_gets_its_first_answer_and_no_second_effect() {
    let (_dir, svc, state) = worker().await;
    let request = attach_request("op-1", VOLUME_1, 0);
    assert_eq!(attach(&svc, request.clone()).await.outcome(), A::Attached);
    let after_first = (
        state.volume_slots("sbx-a").await,
        state.volume_steps().await,
    );

    assert_eq!(attach(&svc, request.clone()).await.outcome(), A::Attached);
    let changed = AttachVolumeRequest {
        slot: 1,
        ..request.clone()
    };
    let refused = svc.attach_volume(Request::new(changed)).await.unwrap_err();
    assert_eq!(refused.code(), Code::AlreadyExists);
    let after = (
        state.volume_slots("sbx-a").await,
        state.volume_steps().await,
    );
    assert_eq!(after, after_first);

    let request = detach_request("op-2", VOLUME_1, "op-1");
    assert_eq!(detach(&svc, request.clone()).await.outcome(), D::Detached);
    let after_first = state.volume_steps().await;
    assert_eq!(detach(&svc, request.clone()).await.outcome(), D::Detached);
    let changed = DetachVolumeRequest {
        attach_operation_id: "op-0".into(),
        ..request
    };
    let refused = svc.detach_volume(Request::new(changed)).await.unwrap_err();
    assert_eq!(refused.code(), Code::AlreadyExists);
    assert_eq!(state.volume_steps().await, after_first);

    // The attach is answered from its record after the detach too: it says
    // what happened then and puts nothing back into the slot.
    let replay = attach(&svc, attach_request("op-1", VOLUME_1, 0)).await;
    assert_eq!(replay.outcome(), A::Attached);
    assert_eq!(state.volume_slots("sbx-a").await, vec![]);
    assert_eq!(state.volume_steps().await, after_first);
}

#[tokio::test]
async fn an_operation_id_of_one_call_is_refused_for_the_other_call() {
    let (_dir, svc, state) = worker().await;
    let attached = attach(&svc, attach_request("op-1", VOLUME_1, 0)).await;
    assert_eq!(attached.outcome(), A::Attached);
    let held = (
        state.volume_slots("sbx-a").await,
        state.volume_steps().await,
    );

    // A detach under the ID of the attach it names: refused, and the volume
    // keeps its slot.
    let reused = detach_request("op-1", VOLUME_1, "op-1");
    let refused = svc.detach_volume(Request::new(reused)).await;
    assert_eq!(
        refused
            .map(|reply| reply.into_inner().outcome())
            .map_err(|status| status.code()),
        Err(Code::AlreadyExists)
    );
    let after = (
        state.volume_slots("sbx-a").await,
        state.volume_steps().await,
    );
    assert_eq!(after, held);

    // The other way: an attach under the ID of a detach puts nothing into
    // the slot that the detach made free.
    let detached = detach(&svc, detach_request("op-2", VOLUME_1, "op-1")).await;
    assert_eq!(detached.outcome(), D::Detached);
    let free = state.volume_steps().await;
    let reused = attach_request("op-2", VOLUME_1, 0);
    let refused = svc.attach_volume(Request::new(reused)).await;
    assert_eq!(
        refused
            .map(|reply| reply.into_inner().outcome())
            .map_err(|status| status.code()),
        Err(Code::AlreadyExists)
    );
    assert_eq!(state.volume_slots("sbx-a").await, vec![]);
    assert_eq!(state.volume_steps().await, free);
}

#[tokio::test]
async fn a_used_operation_id_is_refused_before_an_untaken_mount_shape() {
    let (_dir, svc, state) = worker().await;
    let two_mounts = |operation_id: &str| {
        let mut request = attach_request(operation_id, VOLUME_1, 0);
        request.mounts.push(AttachMount {
            mount_id: "77777777-0000-4000-8000-000000000002".into(),
            path: "/more".into(),
            ..request.mounts[0].clone()
        });
        request
    };
    let one_of_the_mounts = |operation_id: &str| DetachVolumeRequest {
        all_mounts: false,
        mount_ids: vec!["77777777-0000-4000-8000-000000000001".into()],
        ..detach_request(operation_id, VOLUME_1, "op-1")
    };
    let attached = attach(&svc, attach_request("op-1", VOLUME_1, 0)).await;
    assert_eq!(attached.outcome(), A::Attached);
    let detached = detach(&svc, detach_request("op-2", VOLUME_1, "op-1")).await;
    assert_eq!(detached.outcome(), D::Detached);
    let before = state.volume_steps().await;

    // Each ID is used by one call and is other input for both. A new ID gets
    // to the shape, which leaves no record: the second pass reads the same.
    for (operation_id, code) in [
        ("op-1", Code::AlreadyExists),
        ("op-2", Code::AlreadyExists),
        ("op-3", Code::Unimplemented),
        ("op-3", Code::Unimplemented),
    ] {
        let request = Request::new(two_mounts(operation_id));
        let refused = svc.attach_volume(request).await.unwrap_err();
        assert_eq!(refused.code(), code, "attach {operation_id}");
        let request = Request::new(one_of_the_mounts(operation_id));
        let refused = svc.detach_volume(request).await.unwrap_err();
        assert_eq!(refused.code(), code, "detach {operation_id}");
    }

    // A malformed request is refused as such, also under a used ID.
    let mut malformed = two_mounts("op-1");
    malformed.mounts[1].path = malformed.mounts[0].path.clone();
    let refused = svc.attach_volume(Request::new(malformed)).await;
    assert_eq!(refused.unwrap_err().code(), Code::InvalidArgument);
    let mut malformed = one_of_the_mounts("op-2");
    malformed.all_mounts = true;
    let refused = svc.detach_volume(Request::new(malformed)).await;
    assert_eq!(refused.unwrap_err().code(), Code::InvalidArgument);

    assert_eq!(state.volume_slots("sbx-a").await, vec![]);
    assert_eq!(state.volume_steps().await, before);
}

#[tokio::test]
async fn one_attach_uses_up_one_mount_fault() {
    let out_again = evidence(true, false);
    let stays = evidence(false, false);
    for (queued, left) in [
        (
            [Fault::Mount, Fault::MountAndDeviceDetach],
            [out_again, stays],
        ),
        (
            [Fault::MountAndDeviceDetach, Fault::Mount],
            [stays, out_again],
        ),
    ] {
        let (_dir, svc, state) = worker().await;
        for fault in queued {
            state.fail_next_volume_step(fault).await;
        }

        // Each attach fails once, in the order of the queue.
        let first = attach(&svc, attach_request("op-1", VOLUME_1, 0)).await;
        assert_eq!((first.outcome(), first.cleanup), (A::MountFailed, left[0]));
        assert_eq!(state.volume_steps().await, steps(1, 1, 0, 1));
        let second = attach(&svc, attach_request("op-2", VOLUME_2, 1)).await;
        assert_eq!(
            (second.outcome(), second.cleanup),
            (A::MountFailed, left[1])
        );
        assert_eq!(state.volume_steps().await, steps(2, 2, 0, 2));

        // One disk came out again and one stays in its slot, not mounted.
        let stuck = u32::from(left[1] == stays);
        let held = state.volume_slots("sbx-a").await;
        assert_eq!(
            (held.len(), held[0].slot, held[0].mounted),
            (1, stuck, false)
        );
    }
}

#[tokio::test]
async fn a_malformed_request_is_refused_and_leaves_no_record() {
    let (_dir, svc, state) = worker().await;

    let mut malformed = attach_request("op-1", VOLUME_1, 0);
    malformed.mounts[0].path = "data".into();
    let refused = svc
        .attach_volume(Request::new(malformed))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    let malformed = detach_request("", VOLUME_1, "op-1");
    let refused = svc
        .detach_volume(Request::new(malformed))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(state.volume_steps().await, steps(0, 0, 0, 0));

    // The operation_id of the malformed attach is still free.
    let reply = attach(&svc, attach_request("op-1", VOLUME_1, 0)).await;
    assert_eq!(reply.outcome(), A::Attached);
}

#[tokio::test]
async fn a_detach_that_cannot_finish_keeps_the_disk_in_its_slot() {
    let (_dir, svc, state) = worker().await;
    assert_eq!(
        attach(&svc, attach_request("op-1", VOLUME_1, 0))
            .await
            .outcome(),
        A::Attached
    );
    let held = state.volume_slots("sbx-a").await;

    // An earlier attachment of the volume: the disk in the slot is not it.
    let reply = detach(&svc, detach_request("op-2", VOLUME_1, "op-0")).await;
    assert_eq!(reply.outcome(), D::AttachmentNotFound);
    assert_eq!(reply.cleanup, evidence(false, false));
    assert!(!reply.disconnected());
    // A volume that is in no slot of any sandbox.
    let reply = detach(&svc, detach_request("op-3", VOLUME_2, "op-1")).await;
    assert_eq!(reply.outcome(), D::AttachmentNotFound);
    assert!(reply.disconnected());
    assert_eq!(state.volume_slots("sbx-a").await, held);
    assert_eq!(state.volume_steps().await, steps(1, 1, 0, 0));

    state.set_status("sbx-a", status::PAUSED).await.unwrap();
    let reply = detach(&svc, detach_request("op-4", VOLUME_1, "op-1")).await;
    assert_eq!(reply.outcome(), D::SandboxNotRunning);
    assert_eq!(reply.cleanup, None);
    state.set_status("sbx-a", status::RUNNING).await.unwrap();
    assert_eq!(state.volume_slots("sbx-a").await, held);
    assert_eq!(state.volume_steps().await, steps(1, 1, 0, 0));

    state.fail_next_volume_step(Fault::Unmount).await;
    let reply = detach(&svc, detach_request("op-5", VOLUME_1, "op-1")).await;
    assert_eq!(reply.outcome(), D::UnmountFailed);
    assert!(!reply.disconnected());
    assert_eq!(state.volume_slots("sbx-a").await, held);
    assert_eq!(state.volume_steps().await, steps(1, 1, 1, 0));

    state.fail_next_volume_step(Fault::DeviceDetach).await;
    let reply = detach(&svc, detach_request("op-6", VOLUME_1, "op-1")).await;
    assert_eq!(reply.outcome(), D::DeviceDetachFailed);
    assert!(!reply.disconnected());
    let unmounted = state.volume_slots("sbx-a").await;
    assert_eq!((unmounted.len(), unmounted[0].mounted), (1, false));
    assert_eq!(state.volume_steps().await, steps(1, 1, 2, 1));

    // The next detach does not unmount a second time.
    let reply = detach(&svc, detach_request("op-7", VOLUME_1, "op-1")).await;
    assert_eq!(reply.outcome(), D::Detached);
    assert_eq!(state.volume_slots("sbx-a").await, vec![]);
    assert_eq!(state.volume_steps().await, steps(1, 1, 2, 2));
}

#[tokio::test]
async fn a_detach_from_another_sandbox_does_not_say_that_the_disk_is_out() {
    let (_dir, svc, state) = worker().await;
    assert_eq!(
        attach(&svc, attach_request("op-1", VOLUME_1, 0))
            .await
            .outcome(),
        A::Attached
    );
    let held = state.volume_slots("sbx-a").await;

    // No slot of `sbx-b` holds the volume, but a slot of `sbx-a` holds its
    // disk: the worker proves nothing about the disk.
    let elsewhere = DetachVolumeRequest {
        sandbox_id: "sbx-b".into(),
        ..detach_request("op-2", VOLUME_1, "op-1")
    };
    let reply = detach(&svc, elsewhere).await;
    assert_eq!(reply.outcome(), D::AttachmentNotFound);
    assert_eq!(reply.cleanup, evidence(false, false));
    assert!(!reply.disconnected());
    assert_eq!(state.volume_slots("sbx-a").await, held);
    assert_eq!(state.volume_slots("sbx-b").await, vec![]);
    assert_eq!(state.volume_steps().await, steps(1, 1, 0, 0));
}

#[tokio::test]
async fn a_sandbox_that_stops_gives_up_its_slots() {
    let (_dir, svc, state) = worker().await;
    assert_eq!(
        attach(&svc, attach_request("op-1", VOLUME_1, 0))
            .await
            .outcome(),
        A::Attached
    );

    // A paused sandbox keeps its drives, so the volume stays taken.
    state.set_status("sbx-a", status::PAUSED).await.unwrap();
    let elsewhere = AttachVolumeRequest {
        sandbox_id: "sbx-b".into(),
        ..attach_request("op-2", VOLUME_1, 0)
    };
    assert_eq!(
        attach(&svc, elsewhere).await.outcome(),
        A::VolumeAlreadyAttached
    );

    state.set_status("sbx-a", status::STOPPED).await.unwrap();
    assert_eq!(state.volume_slots("sbx-a").await, vec![]);
    let elsewhere = AttachVolumeRequest {
        sandbox_id: "sbx-b".into(),
        ..attach_request("op-3", VOLUME_1, 0)
    };
    assert_eq!(attach(&svc, elsewhere).await.outcome(), A::Attached);
    assert_eq!(state.volume_slots("sbx-b").await.len(), 1);
}

/// A worker whose `sbx-a` holds VOLUME_1 in slot 0, and the request that
/// put it there.
async fn worker_with_a_held_volume() -> (
    tempfile::TempDir,
    SimWorkerApiService,
    SimState,
    AttachVolumeRequest,
) {
    let (dir, svc, state) = worker().await;
    let first = attach_request("op-1", VOLUME_1, 0);
    assert_eq!(attach(&svc, first.clone()).await.outcome(), A::Attached);
    (dir, svc, state, first)
}

async fn start(svc: &SimWorkerApiService, sandbox_id: &str) {
    let request = sbx::StartRequest {
        sandbox_id: sandbox_id.into(),
        blocking: true,
        ..Default::default()
    };
    svc.start_sandbox(Request::new(request)).await.unwrap();
}

/// What must hold when the execution of `sbx-a` ended and the sandbox runs
/// again, with no look at its slots while it was down: the disk of `first`
/// is free for another sandbox, slot 0 is free for another volume, and
/// `first` reads its first answer with no new step.
async fn the_ended_execution_left_no_slot(
    svc: &SimWorkerApiService,
    state: &SimState,
    first: AttachVolumeRequest,
) {
    let elsewhere = AttachVolumeRequest {
        sandbox_id: "sbx-b".into(),
        ..attach_request("op-2", VOLUME_1, 0)
    };
    assert_eq!(attach(svc, elsewhere).await.outcome(), A::Attached);
    let other = attach_request("op-3", VOLUME_2, 0);
    assert_eq!(attach(svc, other).await.outcome(), A::Attached);
    let held = state.volume_slots("sbx-a").await;
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].attach_operation_id, "op-3");

    assert_eq!(attach(svc, first).await.outcome(), A::Attached);
    assert_eq!(state.volume_steps().await, steps(3, 3, 0, 0));
}

#[tokio::test]
async fn a_sandbox_that_stops_and_starts_again_holds_no_volume() {
    let (_dir, svc, state, first) = worker_with_a_held_volume().await;

    let stop = sbx::StopRequest {
        activation_attempt_id: None,
        forced: false,
        sandbox_id: "sbx-a".into(),
        template_filter: None,
        blocking: true,
        immediate_kill: false,
    };
    svc.stop_sandbox(Request::new(stop)).await.unwrap();
    start(&svc, "sbx-a").await;

    the_ended_execution_left_no_slot(&svc, &state, first).await;
}

#[tokio::test]
async fn a_sandbox_that_is_deleted_and_made_again_holds_no_volume() {
    let (_dir, svc, state, first) = worker_with_a_held_volume().await;

    let delete = sbx::DeleteRequest {
        sandbox_id: "sbx-a".into(),
        ..Default::default()
    };
    svc.delete_sandbox(Request::new(delete)).await.unwrap();
    add_running(&state, "sbx-a").await;

    the_ended_execution_left_no_slot(&svc, &state, first).await;
}

#[tokio::test]
async fn a_sandbox_that_is_suspended_and_restored_holds_no_volume() {
    let (_dir, svc, state, first) = worker_with_a_held_volume().await;

    state.suspend_to_shared_dir("sbx-a").await.unwrap();
    state.restore_from_shared_dir("sbx-a").await.unwrap();

    the_ended_execution_left_no_slot(&svc, &state, first).await;
}

#[tokio::test]
async fn a_sandbox_that_stops_behind_a_state_read_holds_no_volume() {
    let (_dir, svc, state, first) = worker_with_a_held_volume().await;

    // The status changes when the read has its answer, with no call of its own.
    state
        .transition_after_next_state_read("sbx-a".into(), status::STOPPED)
        .await;
    let read = sbx::StateRequest {
        sandbox_ids: vec!["sbx-a".into()],
    };
    svc.sandbox_state(Request::new(read)).await.unwrap();
    start(&svc, "sbx-a").await;

    the_ended_execution_left_no_slot(&svc, &state, first).await;
}

/// The calls that end the execution of `sbx-a`.
#[derive(Clone, Copy, Debug)]
enum End {
    SetStatus,
    Transition,
    Remove,
    StateRead,
}

/// Polls `end` once and drops it if it did not finish, as a handler is
/// dropped when its client goes away. Says whether the call finished.
///
/// tokio lets a task pass a fixed number of waits in one turn; after that
/// every wait gives the turn back, also a wait for a lock that is free. So
/// the call starts when `waits` of the turn are used, and each number of
/// `waits` drops it at another of its waits.
async fn end_or_drop(state: &SimState, end: End, waits: usize) -> bool {
    tokio::task::yield_now().await;
    let free = tokio::sync::Mutex::new(());
    for _ in 0..waits {
        drop(free.lock().now_or_never());
    }
    let ids = ["sbx-a".to_owned()];
    match end {
        End::SetStatus => state
            .set_status("sbx-a", status::STOPPED)
            .now_or_never()
            .is_some(),
        End::Transition => state
            .transition("sbx-a", &[status::RUNNING], status::STOPPED)
            .now_or_never()
            .is_some(),
        End::Remove => state.remove("sbx-a").now_or_never().is_some(),
        End::StateRead => state.state_of(&ids).now_or_never().is_some(),
    }
}

#[tokio::test]
async fn a_dropped_call_ends_the_execution_and_its_slots_or_neither() {
    for end in [End::SetStatus, End::Transition, End::Remove, End::StateRead] {
        let (mut dropped, mut finished) = (0, 0);
        for waits in 0..200 {
            let (_dir, svc, state, _first) = worker_with_a_held_volume().await;
            if matches!(end, End::StateRead) {
                state
                    .transition_after_next_state_read("sbx-a".into(), status::STOPPED)
                    .await;
            }
            if end_or_drop(&state, end, waits).await {
                finished += 1;
            } else {
                dropped += 1;
            }
            tokio::task::yield_now().await;

            let record = state.get("sbx-a").await.ok();
            let runs = record.is_some_and(|record| record.status == status::RUNNING);
            let held = state.volume_slots("sbx-a").await.len();
            assert_eq!(held, usize::from(runs), "{end:?} after {waits} waits");
            // The disk is free for another sandbox exactly when the
            // execution that held it ended.
            let elsewhere = AttachVolumeRequest {
                sandbox_id: "sbx-b".into(),
                ..attach_request("op-2", VOLUME_1, 0)
            };
            let expected = if runs {
                A::VolumeAlreadyAttached
            } else {
                A::Attached
            };
            assert_eq!(
                attach(&svc, elsewhere).await.outcome(),
                expected,
                "{end:?} after {waits} waits"
            );
        }
        // Some calls were dropped at a wait and some finished, so the
        // numbers above reached each wait of the call.
        assert!(
            dropped > 0 && finished > 0,
            "{end:?}: {dropped} dropped, {finished} finished"
        );
    }
}

#[tokio::test]
async fn a_lost_reply_is_unknown_until_the_same_request_reads_the_record() {
    // The token paths name files of this test: with none, the client reads
    // the token files of the host when it has them.
    if !crate::enter_sim_worker_process_with_owned_token_files() {
        return;
    }
    let server = crate::SimWorkerHarness::builder("node-a")
        .start()
        .await
        .unwrap();
    server.state().set_volume_slots_per_sandbox(1).await;
    add_running(server.state(), "sbx-a").await;
    let channel = node_api_endpoint(
        server.endpoint(),
        Duration::from_secs(3),
        Duration::from_secs(10),
    )
    .unwrap()
    .connect()
    .await
    .unwrap();
    let mut client = RuntimeClient::new(channel, server.endpoint());
    // Far above the time of an answer, and below the limits of the channel.
    let time_left = Duration::from_secs(5);

    server
        .state()
        .fail_next_volume_step(Fault::LostAttachReply)
        .await;
    let request = attach_request("op-1", VOLUME_1, 0);
    let lost = client
        .attach_volume_once(request.clone(), time_left)
        .await
        .unwrap();
    assert_eq!(lost.outcome(), A::AttachOutcomeUnknown);
    assert_eq!(
        lost.failure_reason(),
        Some(AttachFailureReason::AttachOutcomeUnknown)
    );
    assert!(!lost.safe_to_reuse());
    // The one send did attach; the client did not send a second time.
    assert_eq!(server.state().volume_steps().await, steps(1, 1, 0, 0));

    let read = client.attach_volume_once(request, time_left).await.unwrap();
    assert_eq!(read.outcome(), A::Attached);
    assert_eq!(server.state().volume_steps().await, steps(1, 1, 0, 0));

    let detach = detach_request("op-2", VOLUME_1, "op-1");
    let reply = client.detach_volume_once(detach, time_left).await.unwrap();
    assert_eq!(reply.outcome(), D::Detached);
    assert!(reply.disconnected());
    assert_eq!(server.state().volume_slots("sbx-a").await, vec![]);
}
