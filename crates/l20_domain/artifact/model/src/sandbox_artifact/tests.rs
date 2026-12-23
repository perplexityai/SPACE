use std::str::FromStr;

use super::*;
use pplx_space_cpu_arch::Arch;

#[test]
fn execution_identity_is_nested_in_sandbox_metadata() {
    let metadata = SandboxArtifactMetadata::new(
        SandboxId::from_str("019d84bd-280d-7331-99c6-b63377f3a3a2").unwrap(),
        ExecutionMetadata::initial_firecracker(Arch::Aarch64, vec![]),
        TemplateName::parse("seed").unwrap(),
        None,
    );

    let json = serde_json::to_value(metadata).unwrap();
    assert_eq!(json["schema_version"], 2);
    assert_eq!(json["execution"]["runtime"]["kind"], "firecracker");
    assert_eq!(json["execution"]["runtime"]["version"], "1.15.1");
    assert_eq!(json["execution"]["state_format"]["version"], "9.0.0");
}

#[test]
fn unsupported_schema_version_is_rejected() {
    let json = r#"{
            "schema_version": 1,
            "sandbox_id": "019d84bd-280d-7331-99c6-b63377f3a3a2",
            "execution": {
                "runtime": { "kind": "firecracker", "version": "1.15.1" },
                "guest": { "os": "linux", "architecture": "aarch64" },
                "components": []
            },
            "template": "seed"
        }"#;
    serde_json::from_str::<SandboxArtifactMetadata>(json).unwrap_err();
}

#[test]
fn sandbox_allocation_round_trips_without_changing_legacy_shape() {
    let legacy = serde_json::to_value(SandboxArtifactMetadata::new(
        SandboxId::from_str("019d84bd-280d-7331-99c6-b63377f3a3a2").unwrap(),
        ExecutionMetadata::initial_firecracker(Arch::Aarch64, vec![]),
        TemplateName::parse("seed").unwrap(),
        None,
    ))
    .unwrap();
    for (field, positive) in [("cpu_budget", 8u64), ("guest_memory", 4 * 1024 * 1024)] {
        for budget in [None, Some(positive), Some(0)] {
            let mut value = legacy.clone();
            if let Some(budget) = budget {
                value[field] = budget.into();
            }
            let parsed = serde_json::from_value::<SandboxArtifactMetadata>(value.clone());
            if budget == Some(0) {
                assert!(parsed.is_err(), "zero is not a valid allocation");
            } else {
                assert_eq!(serde_json::to_value(parsed.unwrap()).unwrap(), value);
            }
        }
    }
}
#[test]
fn firmware_contract_survives_disk_metadata_and_refuses_version_downgrade() {
    use pplx_space_execution_spec::guest_image::{
        GuestDiskLayout, GuestImageContract, GuestNetwork, GuestReadiness,
    };
    let image = GuestImageContract::new(
        GuestDiskLayout::OpaqueRawDisk,
        GuestReadiness::TcpService {
            port: std::num::NonZeroU16::new(3389).unwrap(),
        },
        GuestNetwork::SlotDhcpV1,
        pplx_space_execution_spec::guest_image::GuestAgent::Absent,
    )
    .unwrap();
    let metadata = SandboxArtifactMetadata::new(
        SandboxId::new(),
        ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]),
        TemplateName::parse("opaque-image").unwrap(),
        None,
    )
    .with_guest_image(image);
    let value = serde_json::to_value(&metadata).unwrap();
    assert_eq!(
        serde_json::from_value::<SandboxArtifactMetadata>(value.clone())
            .unwrap()
            .guest_image(),
        image
    );
    for version in [1, 2, 3, 5] {
        let mut invalid = value.clone();
        invalid["schema_version"] = version.into();
        serde_json::from_value::<SandboxArtifactMetadata>(invalid).unwrap_err();
    }
    let mut missing = value;
    missing.as_object_mut().unwrap().remove("guest_image");
    assert_eq!(
        serde_json::from_value::<SandboxArtifactMetadata>(missing)
            .unwrap()
            .guest_image(),
        GuestImageContract::default()
    );
}

#[test]
fn legacy_metadata_extensions_remain_readable_but_new_schema_is_strict() {
    let base = serde_json::to_value(SandboxArtifactMetadata::new(
        SandboxId::new(),
        ExecutionMetadata::initial_firecracker(Arch::Aarch64, vec![]),
        TemplateName::parse("seed").unwrap(),
        None,
    ))
    .unwrap();
    for version in [2, 4] {
        let mut document = base.clone();
        document["schema_version"] = version.into();
        document["extension"] = serde_json::json!({"nested": [1, 2]});
        assert_eq!(
            serde_json::from_value::<SandboxArtifactMetadata>(document).is_ok(),
            version == 2
        );
    }
}

/// A schema 4 reader that predates `guest_vcpu` refuses it, so the field must
/// stay out of guest-image files while schema 2 files carry it.
#[test]
fn guest_vcpu_is_recorded_only_where_older_readers_tolerate_it() {
    use pplx_space_execution_spec::guest_image::{
        GuestAgent, GuestDiskLayout, GuestImageContract, GuestNetwork, GuestReadiness,
    };
    let vcpus = |count| Some(VcpuCount::try_from_u32(count).unwrap());
    let legacy = SandboxArtifactMetadata::new(
        SandboxId::new(),
        ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]),
        TemplateName::parse("seed").unwrap(),
        None,
    )
    .with_cpu_budget(vcpus(8));
    let image = GuestImageContract::new(
        GuestDiskLayout::OpaqueRawDisk,
        GuestReadiness::TcpService {
            port: std::num::NonZeroU16::new(3389).unwrap(),
        },
        GuestNetwork::SlotDhcpV1,
        GuestAgent::Absent,
    )
    .unwrap();
    let guest_image = legacy.clone().with_guest_image(image);

    let mut restored = legacy.clone();
    restored.record_guest_vcpu(vcpus(2));
    let parsed: SandboxArtifactMetadata =
        serde_json::from_value(serde_json::to_value(&restored).unwrap()).unwrap();
    assert_eq!(parsed.effective_guest_vcpu(), vcpus(2));

    let mut same_budget = legacy;
    same_budget.record_guest_vcpu(vcpus(8));
    assert!(
        serde_json::to_value(&same_budget)
            .unwrap()
            .get("guest_vcpu")
            .is_none()
    );

    let mut strict = guest_image;
    strict.record_guest_vcpu(vcpus(2));
    assert!(
        serde_json::to_value(&strict)
            .unwrap()
            .get("guest_vcpu")
            .is_none()
    );
    assert_eq!(strict.effective_guest_vcpu(), vcpus(8));
}

/// A sandbox without slots writes the metadata it wrote before the count
/// existed. A count above zero is written to both schemas, and one above the
/// maximum makes the file unreadable rather than a smaller count.
#[test]
fn metadata_records_empty_disk_slots_only_above_zero() {
    let metadata = SandboxArtifactMetadata::new(
        SandboxId::from_str("019d84bd-280d-7331-99c6-b63377f3a3a2").unwrap(),
        ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]),
        TemplateName::parse("seed").unwrap(),
        None,
    );
    let legacy = serde_json::to_value(&metadata).unwrap();
    assert_eq!(legacy.get("empty_disk_slots"), None);
    let parsed = serde_json::from_value::<SandboxArtifactMetadata>(legacy.clone()).unwrap();
    assert_eq!(parsed.empty_disk_slots, EmptyDiskSlots::default());
    assert_eq!(
        serde_json::to_value(metadata.with_empty_disk_slots(EmptyDiskSlots::default())).unwrap(),
        legacy
    );
    for version in [2, 4] {
        let mut recorded = legacy.clone();
        recorded["schema_version"] = version.into();
        recorded["empty_disk_slots"] = 3.into();
        let parsed = serde_json::from_value::<SandboxArtifactMetadata>(recorded.clone()).unwrap();
        assert_eq!(parsed.empty_disk_slots.count(), 3, "schema {version}");
        assert_eq!(serde_json::to_value(&parsed).unwrap(), recorded);
        recorded["empty_disk_slots"] = (EmptyDiskSlots::MAX + 1).into();
        assert!(
            serde_json::from_value::<SandboxArtifactMetadata>(recorded).is_err(),
            "schema {version}"
        );
    }
}
