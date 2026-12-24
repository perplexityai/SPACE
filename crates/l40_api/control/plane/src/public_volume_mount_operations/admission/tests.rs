use std::sync::Arc;

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_public_api::{
    IdempotencyKey, PublicSandboxId, PublicVolumeId, RequestFingerprint,
    limits::MAX_VOLUME_MOUNTS_PER_SANDBOX,
};
use pplx_space_sandbox_model::SandboxLifecycle;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    MountAdmission, MountAdmissionRequest, MountAdmissionStore, MountAdmissionUnavailable,
    MountRefusal, SandboxMountFacts, admit_mount, refused_reservation,
};
use crate::public_operations::{HttpOperationMethod, OperationPathTemplate};
use crate::public_volume_mount_operations::{
    MountReservationKey, MountSlot, MountStateStore, ReserveMountError, ReservedMount,
    VolumeAccess, VolumeAttachment, VolumeFailureReason, VolumeMount, VolumeState,
    fakes::{AdmittedMountOperation, InMemoryMountStateStore, MountStateCalls, failure_under},
};

const fn started(booted_slots: u16) -> SandboxMountFacts {
    SandboxMountFacts {
        lifecycle: SandboxLifecycle::Started,
        booted_slots,
    }
}

#[test]
fn only_a_started_sandbox_that_booted_with_a_slot_takes_a_mount() {
    for lifecycle in SandboxLifecycle::all().iter().copied() {
        let with_slots = admit_mount(SandboxMountFacts {
            lifecycle,
            booted_slots: 2,
        });
        if lifecycle == SandboxLifecycle::Started {
            assert_eq!(with_slots, Ok(2));
        } else {
            assert_eq!(
                with_slots,
                Err(MountRefusal::SandboxNotRunning(lifecycle)),
                "{lifecycle:?}"
            );
        }
        // No slot at boot is the answer in every state.
        assert_eq!(
            admit_mount(SandboxMountFacts {
                lifecycle,
                booted_slots: 0,
            }),
            Err(MountRefusal::LiveAttachUnsupported),
            "{lifecycle:?}"
        );
    }
}

#[test]
fn a_mount_chooses_from_the_slots_of_the_sandbox_up_to_the_cap_of_volumes() {
    let cap = MAX_VOLUME_MOUNTS_PER_SANDBOX;

    assert_eq!(admit_mount(started(1)), Ok(1));
    assert_eq!(admit_mount(started(cap - 1)), Ok(cap - 1));
    assert_eq!(admit_mount(started(cap)), Ok(cap));
    assert_eq!(admit_mount(started(cap + 1)), Ok(cap));
    assert_eq!(admit_mount(started(u16::MAX)), Ok(cap));
}

#[test]
fn each_refusal_has_its_own_reason() {
    let rows = [
        (
            MountRefusal::LiveAttachUnsupported,
            "live_attach_unsupported",
        ),
        (
            MountRefusal::SandboxNotRunning(SandboxLifecycle::Paused),
            "sandbox_not_running",
        ),
        (MountRefusal::VolumeInUse, "volume_in_use"),
        (MountRefusal::PathOverlap, "volume_path_overlap"),
        (MountRefusal::MountLimitReached, "mount_limit_reached"),
    ];
    for (refusal, reason) in rows {
        assert_eq!(refusal.reason(), reason);
    }
}

#[test]
fn a_reservation_that_is_not_made_ends_the_request_without_an_operation() {
    let rows = [
        (
            ReserveMountError::VolumeNotFound,
            Ok(MountAdmission::VolumeNotFound),
        ),
        (
            ReserveMountError::VolumeInUse,
            Ok(MountAdmission::Refused(MountRefusal::VolumeInUse)),
        ),
        (
            ReserveMountError::PathOverlap,
            Ok(MountAdmission::Refused(MountRefusal::PathOverlap)),
        ),
        (
            ReserveMountError::NoFreeSlot,
            Ok(MountAdmission::Refused(MountRefusal::MountLimitReached)),
        ),
        (
            ReserveMountError::Unavailable,
            Err(MountAdmissionUnavailable),
        ),
    ];
    for (error, answer) in rows {
        assert_eq!(refused_reservation(error), answer);
    }
}

/// One organization with one started sandbox of two slots and one
/// `available` volume.
struct Fixture {
    org_id: OrgId,
    user_id: UserId,
    sandbox_id: PublicSandboxId,
    volume_id: PublicVolumeId,
    store: Arc<InMemoryMountStateStore>,
}

impl Fixture {
    fn new() -> Self {
        let fixture = Self {
            org_id: OrgId::from_uuid(Uuid::now_v7()),
            user_id: UserId::new(),
            sandbox_id: PublicSandboxId::from_uuid(Uuid::now_v7()),
            volume_id: PublicVolumeId::from_uuid(Uuid::now_v7()),
            store: Arc::new(InMemoryMountStateStore::new()),
        };
        fixture.store.add_volume(fixture.org_id, fixture.volume_id);
        fixture
            .store
            .set_sandbox(fixture.org_id, fixture.sandbox_id, started(2));
        fixture
    }

    fn add_volume(&self) -> PublicVolumeId {
        let volume_id = PublicVolumeId::from_uuid(Uuid::now_v7());
        self.store.add_volume(self.org_id, volume_id);
        volume_id
    }

    /// A request for the volume of the fixture at `/data`, under `key`.
    fn request(&self, key: &str) -> MountAdmissionRequest {
        self.request_for(self.volume_id, "/data", key)
    }

    /// The fingerprint tells the volume and the path, as the one of the
    /// route does.
    fn request_for(
        &self,
        volume_id: PublicVolumeId,
        path: &str,
        key: &str,
    ) -> MountAdmissionRequest {
        MountAdmissionRequest {
            org_id: self.org_id,
            actor_user_id: self.user_id,
            sandbox_id: self.sandbox_id,
            volume_id,
            path: path.to_owned(),
            subpath: None,
            access: VolumeAccess::Write,
            method: HttpOperationMethod::Post,
            path_template: OperationPathTemplate::new("/v1/sandboxes/{sandbox_id}/mounts"),
            idempotency_key: IdempotencyKey::parse(key).expect("a valid key"),
            request_fingerprint: RequestFingerprint::parse(hex::encode(Sha256::digest(format!(
                "{volume_id}{path}"
            ))))
            .expect("a valid fingerprint"),
        }
    }

    fn state(&self, volume_id: PublicVolumeId) -> VolumeState {
        self.store
            .state(self.org_id, volume_id)
            .expect("the volume exists")
    }

    /// What the store holds that a request can change.
    fn stored(&self) -> Stored {
        Stored {
            state: self.state(self.volume_id),
            slot: self.store.slot(self.org_id, self.volume_id),
            operations: self.store.operations(),
            recorded_requests: self.store.recorded_requests(),
        }
    }

    async fn accepted(&self, request: MountAdmissionRequest) -> AdmittedMountOperation {
        let answer = self.store.admit(request).await;
        let operation = self
            .store
            .operations()
            .pop()
            .expect("the store holds an operation");
        assert_eq!(
            answer,
            Ok(MountAdmission::Accepted {
                operation_id: operation.operation_id
            })
        );
        operation
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Stored {
    state: VolumeState,
    slot: Option<MountSlot>,
    operations: Vec<AdmittedMountOperation>,
    recorded_requests: usize,
}

#[tokio::test]
async fn an_accepted_request_stores_one_operation_and_reserves_the_volume_for_it() {
    let fixture = Fixture::new();

    let operation = fixture.accepted(fixture.request("key-1")).await;

    assert_eq!(
        operation,
        AdmittedMountOperation {
            operation_id: operation.operation_id,
            org_id: fixture.org_id,
            actor_user_id: fixture.user_id,
            mount: VolumeMount {
                volume_id: fixture.volume_id,
                sandbox_id: fixture.sandbox_id,
                path: "/data".to_owned(),
                subpath: None,
                access: VolumeAccess::Write,
            },
            reserved: ReservedMount {
                slot: MountSlot::new(0),
                operation_counter: 1,
            },
        }
    );
    assert_eq!(
        fixture.stored(),
        Stored {
            state: VolumeState::Attaching {
                latest_operation_id: operation.operation_id,
                attachments: vec![VolumeAttachment {
                    sandbox_id: fixture.sandbox_id,
                    path: "/data".to_owned(),
                    subpath: None,
                    access: VolumeAccess::Write,
                    operation_id: operation.operation_id,
                }],
            },
            slot: Some(MountSlot::new(0)),
            operations: vec![operation],
            recorded_requests: 1,
        }
    );
    assert_eq!(
        fixture.store.calls(),
        MountStateCalls {
            admit: 1,
            ..MountStateCalls::default()
        }
    );
}

#[tokio::test]
async fn the_same_request_under_its_key_answers_with_the_first_operation_and_stores_nothing() {
    let fixture = Fixture::new();
    let operation = fixture.accepted(fixture.request("key-1")).await;
    let stored = fixture.stored();
    let replayed = Ok(MountAdmission::Replayed {
        operation_id: operation.operation_id,
    });

    assert_eq!(
        fixture.store.admit(fixture.request("key-1")).await,
        replayed
    );
    assert_eq!(fixture.stored(), stored);

    // The answer does not read the sandbox or the volume again: it is the
    // same when the sandbox no longer takes a mount.
    fixture.store.set_sandbox(
        fixture.org_id,
        fixture.sandbox_id,
        SandboxMountFacts {
            lifecycle: SandboxLifecycle::Paused,
            booted_slots: 0,
        },
    );
    assert_eq!(
        fixture.store.admit(fixture.request("key-1")).await,
        replayed
    );
    assert_eq!(fixture.stored(), stored);
}

#[tokio::test]
async fn a_key_used_for_another_request_is_a_conflict_and_stores_nothing() {
    let fixture = Fixture::new();
    fixture.accepted(fixture.request("key-1")).await;
    let other = fixture.add_volume();
    let stored = fixture.stored();

    let answer = fixture
        .store
        .admit(fixture.request_for(other, "/cache", "key-1"))
        .await;

    assert_eq!(answer, Ok(MountAdmission::IdempotencyConflict));
    assert_eq!(fixture.stored(), stored);
    assert_eq!(
        fixture.state(other),
        VolumeState::Available {
            latest_operation_id: None
        }
    );
}

/// Makes the second request of a case from the fixture of that case.
type SecondRequest<'a> = &'a dyn Fn(&Fixture) -> MountAdmissionRequest;

#[tokio::test]
async fn a_key_belongs_to_one_organization_method_and_path() {
    // Each case is the same key in one other part of its name. Each has a
    // sandbox and a volume that take the mount, so that only the key can
    // turn the request away.
    let other_organization = |fixture: &Fixture| {
        let org_id = OrgId::from_uuid(Uuid::now_v7());
        let sandbox_id = PublicSandboxId::from_uuid(Uuid::now_v7());
        let volume_id = PublicVolumeId::from_uuid(Uuid::now_v7());
        fixture.store.add_volume(org_id, volume_id);
        fixture.store.set_sandbox(org_id, sandbox_id, started(2));
        MountAdmissionRequest {
            org_id,
            sandbox_id,
            ..fixture.request_for(volume_id, "/data", "key-1")
        }
    };
    let other_method = |fixture: &Fixture| MountAdmissionRequest {
        method: HttpOperationMethod::Patch,
        ..fixture.request_for(fixture.add_volume(), "/cache", "key-1")
    };
    let other_path = |fixture: &Fixture| MountAdmissionRequest {
        path_template: OperationPathTemplate::new("/v1/other"),
        ..fixture.request_for(fixture.add_volume(), "/cache", "key-1")
    };
    let cases: [(&str, SecondRequest<'_>); 3] = [
        ("another organization", &other_organization),
        ("another method", &other_method),
        ("another path", &other_path),
    ];
    for (case, request) in cases {
        let fixture = Fixture::new();
        fixture.accepted(fixture.request("key-1")).await;

        let answer = fixture.store.admit(request(&fixture)).await;

        assert!(
            matches!(answer, Ok(MountAdmission::Accepted { .. })),
            "{case}: {answer:?}"
        );
        assert_eq!(fixture.store.recorded_requests(), 2, "{case}");
    }
}

#[tokio::test]
async fn a_refused_request_stores_nothing_and_its_key_is_free_for_the_next_one() {
    let not_running = SandboxMountFacts {
        lifecycle: SandboxLifecycle::Paused,
        booted_slots: 2,
    };
    let rows = [
        (started(0), MountRefusal::LiveAttachUnsupported),
        (
            not_running,
            MountRefusal::SandboxNotRunning(SandboxLifecycle::Paused),
        ),
    ];
    for (facts, refusal) in rows {
        let fixture = Fixture::new();
        fixture
            .store
            .set_sandbox(fixture.org_id, fixture.sandbox_id, facts);
        let before = fixture.stored();

        let answer = fixture.store.admit(fixture.request("key-1")).await;

        assert_eq!(answer, Ok(MountAdmission::Refused(refusal)));
        assert_eq!(fixture.stored(), before, "{refusal:?}");

        // The refusal left no record of the key.
        fixture
            .store
            .set_sandbox(fixture.org_id, fixture.sandbox_id, started(2));
        fixture.accepted(fixture.request("key-1")).await;
    }
}

#[tokio::test]
async fn a_sandbox_or_a_volume_that_the_organization_does_not_have_is_not_found() {
    let fixture = Fixture::new();
    let before = fixture.stored();

    let mut unknown_sandbox = fixture.request("key-1");
    unknown_sandbox.sandbox_id = PublicSandboxId::from_uuid(Uuid::now_v7());
    let mut unknown_volume = fixture.request("key-2");
    unknown_volume.volume_id = PublicVolumeId::from_uuid(Uuid::now_v7());
    let mut other_org = fixture.request("key-3");
    other_org.org_id = OrgId::from_uuid(Uuid::now_v7());

    assert_eq!(
        fixture.store.admit(unknown_sandbox).await,
        Ok(MountAdmission::SandboxNotFound)
    );
    assert_eq!(
        fixture.store.admit(unknown_volume).await,
        Ok(MountAdmission::VolumeNotFound)
    );
    assert_eq!(
        fixture.store.admit(other_org).await,
        Ok(MountAdmission::SandboxNotFound)
    );
    assert_eq!(fixture.stored(), before);
}

#[tokio::test]
async fn a_volume_that_is_not_available_is_in_use_for_every_sandbox() {
    let fixture = Fixture::new();
    fixture.accepted(fixture.request("key-1")).await;
    let other_sandbox = PublicSandboxId::from_uuid(Uuid::now_v7());
    fixture
        .store
        .set_sandbox(fixture.org_id, other_sandbox, started(2));
    let stored = fixture.stored();

    // A mount in progress counts, in the same sandbox and in another one.
    let mut elsewhere = fixture.request_for(fixture.volume_id, "/other", "key-2");
    elsewhere.sandbox_id = other_sandbox;
    for request in [
        fixture.request_for(fixture.volume_id, "/other", "key-3"),
        elsewhere,
    ] {
        assert_eq!(
            fixture.store.admit(request).await,
            Ok(MountAdmission::Refused(MountRefusal::VolumeInUse))
        );
        assert_eq!(fixture.stored(), stored);
    }
}

#[tokio::test]
async fn a_path_that_overlaps_a_mount_of_the_sandbox_is_refused_and_a_sibling_is_not() {
    let fixture = Fixture::new();
    fixture
        .store
        .set_sandbox(fixture.org_id, fixture.sandbox_id, started(8));
    fixture
        .accepted(fixture.request_for(fixture.volume_id, "/data/set", "key-1"))
        .await;
    let stored = fixture.stored();

    for (index, path) in ["/data/set", "/data", "/data/set/inner"]
        .into_iter()
        .enumerate()
    {
        let volume_id = fixture.add_volume();
        let answer = fixture
            .store
            .admit(fixture.request_for(volume_id, path, &format!("overlap-{index}")))
            .await;

        assert_eq!(
            answer,
            Ok(MountAdmission::Refused(MountRefusal::PathOverlap)),
            "{path}"
        );
        assert_eq!(fixture.stored(), stored, "{path}");
        assert_eq!(
            fixture.state(volume_id),
            VolumeState::Available {
                latest_operation_id: None
            },
            "{path}"
        );
        assert_eq!(
            fixture.store.slot(fixture.org_id, volume_id),
            None,
            "{path}"
        );
    }

    let sibling = fixture.add_volume();
    let operation = fixture
        .accepted(fixture.request_for(sibling, "/data/other", "sibling"))
        .await;
    assert_eq!(operation.reserved.slot, MountSlot::new(1));
}

#[tokio::test]
async fn a_mount_takes_the_lowest_free_slot_and_none_when_every_slot_is_held() {
    let fixture = Fixture::new();
    fixture
        .store
        .set_sandbox(fixture.org_id, fixture.sandbox_id, started(3));
    let mut volumes = vec![fixture.volume_id];
    let mut operations = Vec::new();
    for index in 0..3_u16 {
        let volume_id = *volumes.last().expect("a volume");
        let operation = fixture
            .accepted(fixture.request_for(volume_id, &format!("/m{index}"), &format!("k{index}")))
            .await;
        assert_eq!(operation.reserved.slot, MountSlot::new(index));
        operations.push(operation);
        volumes.push(fixture.add_volume());
    }
    let fourth = *volumes.last().expect("a volume");
    let stored = fixture.store.operations();

    // Every slot the sandbox booted with is held.
    let full = fixture
        .store
        .admit(fixture.request_for(fourth, "/m3", "k3"))
        .await;

    assert_eq!(
        full,
        Ok(MountAdmission::Refused(MountRefusal::MountLimitReached))
    );
    assert_eq!(fixture.store.operations(), stored);
    assert_eq!(fixture.store.recorded_requests(), 3);
    assert_eq!(
        fixture.state(fourth),
        VolumeState::Available {
            latest_operation_id: None
        }
    );
    assert_eq!(fixture.store.slot(fixture.org_id, fourth), None);

    // A mount that is failed_bound keeps its slot.
    let key = |operation: &AdmittedMountOperation| MountReservationKey {
        org_id: fixture.org_id,
        volume_id: operation.mount.volume_id,
        operation_id: operation.operation_id,
    };
    let claim = fixture.store.claim(operations[1].operation_id);
    fixture
        .store
        .fail(
            key(&operations[1]),
            VolumeFailureReason::MountFailed,
            failure_under(&claim),
        )
        .await
        .expect("the mount is recorded as failed");
    assert_eq!(
        fixture
            .store
            .admit(fixture.request_for(fourth, "/m3", "k3"))
            .await,
        Ok(MountAdmission::Refused(MountRefusal::MountLimitReached))
    );
    assert_eq!(
        fixture.store.slot(fixture.org_id, volumes[1]),
        Some(MountSlot::new(1))
    );

    // A cancelled mount frees its slot, and the next mount takes that one.
    let claim = fixture.store.claim(operations[0].operation_id);
    fixture
        .store
        .cancel(key(&operations[0]), failure_under(&claim))
        .await
        .expect("the mount is cancelled");
    assert_eq!(fixture.store.slot(fixture.org_id, volumes[0]), None);
    let next = fixture
        .accepted(fixture.request_for(fourth, "/m3", "k3"))
        .await;
    assert_eq!(next.reserved.slot, MountSlot::new(0));
}

#[tokio::test]
async fn a_sandbox_holds_no_more_volumes_than_the_cap_however_many_slots_it_has() {
    let fixture = Fixture::new();
    let cap = MAX_VOLUME_MOUNTS_PER_SANDBOX;
    fixture
        .store
        .set_sandbox(fixture.org_id, fixture.sandbox_id, started(cap + 4));
    let mut volume_id = fixture.volume_id;
    for index in 0..cap {
        fixture
            .accepted(fixture.request_for(volume_id, &format!("/m{index}"), &format!("k{index}")))
            .await;
        volume_id = fixture.add_volume();
    }

    let over = fixture
        .store
        .admit(fixture.request_for(volume_id, "/over", "over"))
        .await;

    assert_eq!(
        over,
        Ok(MountAdmission::Refused(MountRefusal::MountLimitReached))
    );
    assert_eq!(fixture.store.operations().len(), usize::from(cap));
    assert_eq!(fixture.store.slot(fixture.org_id, volume_id), None);
}

#[tokio::test]
async fn each_reservation_of_a_volume_counts_one_up() {
    let fixture = Fixture::new();
    let first = fixture.accepted(fixture.request("key-1")).await;
    assert_eq!(first.reserved.operation_counter, 1);
    let claim = fixture.store.claim(first.operation_id);
    fixture
        .store
        .cancel(
            MountReservationKey {
                org_id: fixture.org_id,
                volume_id: fixture.volume_id,
                operation_id: first.operation_id,
            },
            failure_under(&claim),
        )
        .await
        .expect("the mount is cancelled");

    let second = fixture.accepted(fixture.request("key-2")).await;

    assert_eq!(second.reserved.operation_counter, 2);
    // A refused request does not count.
    let other = fixture.add_volume();
    fixture
        .store
        .admit(fixture.request_for(other, "/data/inner", "key-3"))
        .await
        .expect("the store answers");
    let third = fixture
        .accepted(fixture.request_for(other, "/cache", "key-4"))
        .await;
    assert_eq!(third.reserved.operation_counter, 1);
}

#[tokio::test]
async fn a_store_that_does_not_answer_stores_nothing() {
    let fixture = Fixture::new();
    let before = fixture.stored();
    fixture.store.set_unavailable(true);

    let answer = fixture.store.admit(fixture.request("key-1")).await;

    assert_eq!(answer, Err(MountAdmissionUnavailable));
    fixture.store.set_unavailable(false);
    assert_eq!(fixture.stored(), before);
    fixture.accepted(fixture.request("key-1")).await;
}

#[test]
fn the_debug_text_of_a_request_holds_neither_path() {
    let fixture = Fixture::new();
    let mut request = fixture.request_for(fixture.volume_id, "/secret-project", "key-1");
    request.subpath = Some("client-name".to_owned());

    let text = format!("{request:?}");

    assert!(!text.contains("secret-project"), "{text}");
    assert!(!text.contains("client-name"), "{text}");
    assert!(text.contains(&fixture.volume_id.to_string()), "{text}");
}
