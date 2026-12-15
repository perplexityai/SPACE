use super::*;
use pplx_space_execution_spec::{BalloonDevice, ExecutionMetadata, TokenBucket};
use serde_json::{Value, json};

pub(crate) fn input() -> GuestBoot<'static> {
    GuestBoot {
        guest: GuestPlatform {
            os: GuestOperatingSystem::Linux,
            architecture: Arch::Aarch64,
        },
        cpus: VcpuCount::try_from_u32(2).unwrap(),
        memory_mib: NonZeroU64::new(1024).unwrap(),
        guest_cid: NonZeroU32::new(3).unwrap(),
        tap: "tap0",
        mac: "02:00:00:00:00:01",
        disk_rate: Some(RateLimiter {
            bandwidth: TokenBucket {
                size: 1_048_576,
                refill_time_ms: 1000,
            },
            operations: TokenBucket {
                size: 100,
                refill_time_ms: 1000,
            },
        }),
        network_rate: None,
        balloon: None,
        huge_pages: false,
        console: false,
        builder: false,
        source: BootSource::LinuxDirect,
        empty_disk_slots: EmptyDiskSlots::default(),
    }
}

#[test]
fn cold_boot_adapters_preserve_resources_and_choose_their_device_model() {
    for runtime in [RuntimeKind::Firecracker, RuntimeKind::CloudHypervisor] {
        let mut input = input();
        input.network_rate = input.disk_rate;
        let config: Value = serde_json::from_str(&configuration(runtime, &input).unwrap()).unwrap();
        let (args, memory, drive) = match runtime {
            RuntimeKind::Firecracker => {
                assert_eq!(config["machine-config"]["vcpu_count"], 2);
                assert_eq!(config["drives"][0]["path_on_host"], "/rootfs.ext4");
                assert_eq!(config["vsock"]["uds_path"], "/v.sock");
                assert_eq!(config["network-interfaces"][0]["host_dev_name"], "tap0");
                (
                    &config["boot-source"]["boot_args"],
                    config["machine-config"]["mem_size_mib"].as_u64().unwrap() * 1024 * 1024,
                    &config["drives"][0]["rate_limiter"],
                )
            }
            RuntimeKind::CloudHypervisor => {
                assert_eq!(config["cpus"]["boot_vcpus"], 2);
                assert_eq!(config["disks"][0]["path"], "/rootfs.ext4");
                assert_eq!(config["vsock"]["socket"], "/v.sock");
                assert_eq!(config["net"][0]["tap"], "tap0");
                assert_eq!(config["landlock_enable"], true);
                assert_eq!(
                    config["net"][0]["rate_limiter_config"],
                    json!({
                        "bandwidth": {"size": 1_048_576, "refill_time": 1000},
                        "ops": {"size": 100, "refill_time": 1000},
                    })
                );
                (
                    &config["payload"]["cmdline"],
                    config["memory"]["size"].as_u64().unwrap(),
                    &config["disks"][0]["rate_limiter_config"],
                )
            }
            RuntimeKind::Gvisor => unreachable!(),
        };
        assert_eq!(memory, 1_073_741_824);
        assert_eq!(
            config["vsock"]["cid"]
                .as_u64()
                .or(config["vsock"]["guest_cid"].as_u64()),
            Some(3)
        );
        assert_eq!(
            drive,
            &json!({ "bandwidth": { "size": 1_048_576, "refill_time": 1000 }, "ops": { "size": 100, "refill_time": 1000 } })
        );
        let args = args.as_str().unwrap();
        assert!(args.contains("root=/dev/vda"));
        assert!(
            !args.contains("clocksource=kvm-clock"),
            "ARM guest must choose its own clock"
        );
        assert_eq!(
            args.contains("pci=off"),
            runtime == RuntimeKind::Firecracker
        );
        assert_eq!(
            args.contains("net.ifnames=0"),
            runtime == RuntimeKind::CloudHypervisor
        );
        assert!(!args.contains("console="));
    }
}

#[test]
fn standalone_console_matches_the_guest_platform_uart() {
    for (architecture, device) in [(Arch::Aarch64, "ttyAMA0"), (Arch::X86_64, "ttyS0")] {
        let mut boot = input();
        boot.guest.architecture = architecture;
        boot.console = true;
        let text = configuration(RuntimeKind::CloudHypervisor, &boot).unwrap();
        let config: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(config["serial"]["mode"], "Tty");
        assert_eq!(config["console"]["mode"], "Off");
        assert!(
            config["payload"]["cmdline"]
                .as_str()
                .unwrap()
                .contains(&format!("console={device}"))
        );
    }
}

#[test]
fn firecracker_retains_balloon_network_and_console_configuration() {
    let mut input = input();
    input.guest.architecture = Arch::X86_64;
    input.console = true;
    input.builder = true;
    input.huge_pages = true;
    input.network_rate = input.disk_rate;
    for device in [
        BalloonDevice::FreePageHinting,
        BalloonDevice::FreePageReporting,
    ] {
        input.balloon = Some(BalloonConfig::new(device, 1));
        let config: Value =
            serde_json::from_str(&configuration(RuntimeKind::Firecracker, &input).unwrap())
                .unwrap();
        let args = config["boot-source"]["boot_args"].as_str().unwrap();
        assert!(args.contains("8250.nr_uarts=1 console=ttyS0"));
        assert!(args.contains("clocksource=kvm-clock"));
        assert!(args.contains("pci=off i8042.noaux i8042.nomux i8042.dumbkbd"));
        assert!(args.contains(pplx_space_template_runtime::TEMPLATE_RUNTIME_BUILD_MASK));
        assert_eq!(config["machine-config"]["huge_pages"], "2M");
        assert_eq!(
            config["balloon"]["free_page_hinting"],
            device == BalloonDevice::FreePageHinting
        );
        assert_eq!(
            config["balloon"]["free_page_reporting"],
            device == BalloonDevice::FreePageReporting
        );
        assert_eq!(
            config["network-interfaces"][0]["rx_rate_limiter"],
            config["drives"][0]["rate_limiter"]
        );
        assert_eq!(
            config["network-interfaces"][0]["tx_rate_limiter"],
            config["drives"][0]["rate_limiter"]
        );
    }
}

#[test]
fn firecracker_adds_i8042_boot_args_only_on_x86_64() {
    let mut boot = input();
    boot.guest.architecture = Arch::Aarch64;
    let config: Value =
        serde_json::from_str(&configuration(RuntimeKind::Firecracker, &boot).unwrap()).unwrap();
    let args = config["boot-source"]["boot_args"].as_str().unwrap();
    assert!(args.contains("pci=off"));
    assert!(!args.contains("i8042"));
}

#[test]
fn standalone_admission_rejects_extra_devices_and_host_paths() {
    let text = configuration(RuntimeKind::CloudHypervisor, &input()).unwrap();
    validate_standalone(RuntimeKind::CloudHypervisor, &text, BootSource::LinuxDirect).unwrap();
    let original: Value = serde_json::from_str(&text).unwrap();
    for (pointer, replacement) in [
        ("/payload/kernel", json!("/etc/shadow")),
        ("/vsock/socket", json!("/outside/socket")),
        ("/disks/0/path", json!("/dev/host")),
        ("/landlock_enable", json!(false)),
        ("/memory/shared", json!(true)),
        ("/disks/0/backing_files", json!(true)),
        ("/net/0/num_queues", json!(8)),
    ] {
        let mut config = original.clone();
        *config.pointer_mut(pointer).unwrap() = replacement;
        assert!(
            validate_standalone(
                RuntimeKind::CloudHypervisor,
                &config.to_string(),
                BootSource::LinuxDirect
            )
            .is_err(),
            "{pointer}"
        );
    }
    let mut extra = original;
    extra["devices"] = json!([{ "path": "/dev/vfio/3" }]);
    validate_standalone(
        RuntimeKind::CloudHypervisor,
        &extra.to_string(),
        BootSource::LinuxDirect,
    )
    .unwrap_err();
}

#[test]
fn standalone_refuses_unqualified_memory_devices() {
    for balloon in [false, true] {
        let mut boot = input();
        if balloon {
            boot.balloon = Some(BalloonConfig::new(BalloonDevice::FreePageHinting, 1));
        } else {
            boot.huge_pages = true;
        }
        assert!(matches!(
            configuration(RuntimeKind::CloudHypervisor, &boot),
            Err(BootConfigError::UnsupportedFeature { .. })
        ));
    }
}

#[test]
fn persisted_ch_state_rebinds_host_resources_but_preserves_guest_identity() {
    for (os, source_kind) in [
        (GuestOperatingSystem::Linux, BootSource::LinuxDirect),
        (GuestOperatingSystem::Windows, BootSource::Uefi),
    ] {
        let mut source_input = input();
        source_input.guest = GuestPlatform {
            os,
            architecture: Arch::X86_64,
        };
        source_input.source = source_kind;
        let source = validate_standalone(
            RuntimeKind::CloudHypervisor,
            &configuration(RuntimeKind::CloudHypervisor, &source_input).unwrap(),
            source_kind,
        )
        .unwrap();
        let state = json!({"id":"vm", "snapshots":{}, "snapshot_data":{"sample":[1,2,3]}});
        let encoded = source.capture_state(state.clone()).unwrap();
        let mut target_input = source_input;
        target_input.tap = "tap9";
        target_input.mac = "02:00:00:00:00:09";
        target_input.guest_cid = NonZeroU32::new(12).unwrap();
        target_input.disk_rate = None;
        let mut target = validate_standalone(
            RuntimeKind::CloudHypervisor,
            &configuration(RuntimeKind::CloudHypervisor, &target_input).unwrap(),
            source_kind,
        )
        .unwrap();
        let rate = pplx_space_execution_spec::RateLimiter {
            bandwidth: pplx_space_execution_spec::TokenBucket {
                size: 123456,
                refill_time_ms: 1000,
            },
            operations: pplx_space_execution_spec::TokenBucket {
                size: 123,
                refill_time_ms: 1000,
            },
        };
        target.set_disk_rate(rate);
        let (restored, restored_state) = target.restore_state(&encoded).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&restored_state).unwrap(),
            state
        );
        let config: Value = serde_json::from_slice(&restored.encode().unwrap()).unwrap();
        assert_eq!(config["net"][0]["tap"], "tap9");
        assert_eq!(config["net"][0]["mac"], "02:00:00:00:00:01");
        assert_eq!(config["vsock"]["cid"], 3);
        assert_eq!(config["vsock"]["id"], "space-vsock");
        assert_eq!(
            config["disks"][0]["rate_limiter_config"]["bandwidth"]["size"],
            123456
        );
        assert_eq!(
            config["disks"][0]["rate_limiter_config"]["ops"]["size"],
            123
        );
        match source_kind {
            BootSource::LinuxDirect => assert_eq!(config["payload"]["kernel"], "/vmlinux.bin"),
            BootSource::Uefi => {
                assert_eq!(config["payload"], json!({"firmware": "/firmware.fd"}));
                assert_eq!(config["cpus"]["kvm_hyperv"], true);
            }
        }
        assert_eq!(
            config["landlock_rules"],
            json!([{"path":"/state","access":"rw"}])
        );
        // A restored execution remains capturable without reverting its guest identity.
        restored.capture_state(state).unwrap();
    }
}

#[test]
fn persisted_ch_state_refuses_unknown_formats_devices_and_resource_mismatch() {
    let boot = validate_standalone(
        RuntimeKind::CloudHypervisor,
        &configuration(RuntimeKind::CloudHypervisor, &input()).unwrap(),
        BootSource::LinuxDirect,
    )
    .unwrap();
    let baseline: Value = serde_json::from_slice(&boot.capture_state(json!({})).unwrap()).unwrap();
    for (pointer, value) in [
        ("/version", json!("future-format")),
        ("/configuration/disks/0/path", json!("/etc/shadow")),
        ("/configuration/landlock_enable", json!(false)),
        ("/configuration/landlock_rules/0/path", json!("/")),
        ("/configuration/cpus/boot_vcpus", json!(8)),
        (
            "/configuration/memory/size",
            json!(8 * 1024 * 1024 * 1024u64),
        ),
    ] {
        let mut invalid = baseline.clone();
        *invalid.pointer_mut(pointer).unwrap() = value;
        assert!(
            boot.restore_state(&serde_json::to_vec(&invalid).unwrap())
                .is_err(),
            "{pointer}"
        );
    }
    let mut unknown_device = baseline;
    unknown_device["configuration"]["devices"] = json!([{"path":"/sys/devices/example"}]);
    boot.restore_state(&serde_json::to_vec(&unknown_device).unwrap())
        .unwrap_err();
}

#[test]
fn firmware_boot_keeps_linux_inputs_out_of_the_device_model() {
    let mut boot = input();
    boot.guest = GuestPlatform {
        os: GuestOperatingSystem::Windows,
        architecture: Arch::X86_64,
    };
    boot.source = BootSource::Uefi;
    let text = configuration(RuntimeKind::CloudHypervisor, &boot).unwrap();
    validate_standalone(RuntimeKind::CloudHypervisor, &text, BootSource::Uefi).unwrap();
    let config: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(config["payload"], json!({"firmware": "/firmware.fd"}));
    assert_eq!(config["cpus"]["kvm_hyperv"], true);
    for (field, value) in [
        ("kernel", json!("/vmlinux.bin")),
        ("cmdline", json!("root=/dev/vda")),
        ("initramfs", json!("/initrd.img")),
        ("firmware", json!("/etc/shadow")),
    ] {
        let mut changed = config.clone();
        changed["payload"][field] = value;
        validate_standalone(
            RuntimeKind::CloudHypervisor,
            &changed.to_string(),
            BootSource::Uefi,
        )
        .unwrap_err();
    }
    validate_standalone(RuntimeKind::CloudHypervisor, &text, BootSource::LinuxDirect).unwrap_err();
    configuration(RuntimeKind::Firecracker, &boot).unwrap_err();
    boot.builder = true;
    configuration(RuntimeKind::CloudHypervisor, &boot).unwrap_err();
    boot.builder = false;
    boot.guest.os = GuestOperatingSystem::Linux;
    // Rendering follows the qualified boot protocol; OS identity is not a proxy.
    assert_eq!(
        configuration(RuntimeKind::CloudHypervisor, &boot).unwrap(),
        text
    );
}

#[test]
fn image_policy_is_qualified_by_boot_contract() {
    use pplx_space_execution_spec::guest_image::{
        GuestAgent, GuestDiskLayout, GuestImageContract, GuestNetwork, GuestReadiness,
    };
    let catalog =
        crate::catalog::CompiledEnvironment::cached_for_architecture(Arch::X86_64).unwrap();
    for environment in catalog {
        let execution = environment.definition().execution_requirements().unwrap();
        let source = BootSource::from_execution(&execution).unwrap();
        assert_eq!(
            GuestProfile::resolve(&execution, GuestImageContract::default()).is_ok(),
            source == BootSource::LinuxDirect
        );
        for disk in [
            GuestDiskLayout::Ext4Filesystem,
            GuestDiskLayout::OpaqueRawDisk,
        ] {
            for network in [GuestNetwork::KernelSlotIpv4V1, GuestNetwork::SlotDhcpV1] {
                for agent in [GuestAgent::Spaced, GuestAgent::Absent] {
                    let image = GuestImageContract::new(
                        disk,
                        GuestReadiness::TcpService {
                            port: std::num::NonZeroU16::new(22).unwrap(),
                        },
                        network,
                        agent,
                    )
                    .unwrap();
                    let result = GuestProfile::resolve(&execution, image);
                    let expected = source == BootSource::Uefi
                        && disk == GuestDiskLayout::OpaqueRawDisk
                        && network == GuestNetwork::SlotDhcpV1
                        && agent == GuestAgent::Absent;
                    assert_eq!(result.is_ok(), expected, "{} {image:?}", environment.name());
                    if let Ok(profile) = result {
                        assert!(profile.uses_dhcp());
                        assert_eq!(profile.shutdown(), GuestShutdown::Acpi);
                    }
                }
            }
        }
    }
}

#[test]
fn historical_arm_firecracker_resolves_without_qualifying_unknown_bindings() {
    use pplx_space_execution_spec::{ArtifactComponentKind, ArtifactComponentMetadata};
    let kernel = ArtifactComponentMetadata {
        kind: ArtifactComponentKind::Kernel,
        role: None,
        format: None,
        version: Some("6.1.158".parse().unwrap()),
        digest: None,
    };
    for components in [vec![], vec![kernel]] {
        let execution = ExecutionMetadata::initial_firecracker(Arch::Aarch64, components);
        assert_eq!(
            GuestProfile::resolve(&execution, Default::default())
                .unwrap()
                .shutdown(),
            GuestShutdown::AgentFlush
        );
        let unknown = execution.with_environment(
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .parse()
                .unwrap(),
        );
        GuestProfile::resolve(&unknown, Default::default()).unwrap_err();
    }
}

#[test]
fn rate_limiter_json_matches_firecracker_contract() {
    let limiter = RateLimiter {
        bandwidth: TokenBucket {
            size: 104_857_600,
            refill_time_ms: 1000,
        },
        operations: TokenBucket {
            size: 5_000,
            refill_time_ms: 5_000,
        },
    };
    assert_eq!(
        firecracker::rate_limiter_json(&limiter),
        json!({
            "bandwidth": { "size": 104_857_600, "refill_time": 1000 },
            "ops": { "size": 5_000, "refill_time": 5_000 }
        })
    );
}

#[test]
fn balloon_device_json_matches_firecracker_contract_for_each_mode() {
    use pplx_space_firecracker_api::FirecrackerBalloon;

    let device = |amount_mib, deflate_on_oom, stats_polling_interval_s, hinting, reporting| {
        FirecrackerBalloon {
            amount_mib,
            deflate_on_oom,
            stats_polling_interval_s,
            free_page_hinting: hinting,
            free_page_reporting: reporting,
        }
    };
    let cases = [
        (
            BalloonConfig::new(
                BalloonDevice::Inflate {
                    amount_mib: NonZeroU32::new(1024).unwrap(),
                    deflate_on_oom: true,
                },
                0,
            ),
            json!({
                "amount_mib": 1024,
                "deflate_on_oom": true,
                "stats_polling_interval_s": 0,
                "free_page_hinting": false,
                "free_page_reporting": false
            }),
            device(1024, true, 0, false, false),
        ),
        (
            BalloonConfig::new(BalloonDevice::FreePageReporting, 5),
            json!({
                "amount_mib": 0,
                "deflate_on_oom": false,
                "stats_polling_interval_s": 5,
                "free_page_hinting": false,
                "free_page_reporting": true
            }),
            device(0, false, 5, false, true),
        ),
        (
            BalloonConfig::new(BalloonDevice::FreePageHinting, 0),
            json!({
                "amount_mib": 0,
                "deflate_on_oom": false,
                "stats_polling_interval_s": 0,
                "free_page_hinting": true,
                "free_page_reporting": false
            }),
            device(0, false, 0, true, false),
        ),
    ];
    for (config, expected, reported) in cases {
        assert_eq!(firecracker::balloon_json(config), expected, "{config:?}");
        // What Firecracker reports back for the device maps to the same mode.
        assert_eq!(firecracker::balloon_mode(reported), config.mode());
    }
}

fn firecracker_config(slots: u8) -> Value {
    let mut boot = input();
    boot.empty_disk_slots = EmptyDiskSlots::new(slots).unwrap();
    serde_json::from_str(&configuration(RuntimeKind::Firecracker, &boot).unwrap()).unwrap()
}

fn slot_drive(index: u8) -> Value {
    json!({
        "drive_id": format!("slot_{index}"),
        "path_on_host": format!("/slot_{index}.img"),
        "is_root_device": false,
        "is_read_only": false,
    })
}

fn root_drive() -> Value {
    json!({
        "drive_id": "rootfs",
        "path_on_host": "/rootfs.ext4",
        "is_root_device": true,
        "is_read_only": false,
        "rate_limiter": {
            "bandwidth": { "size": 1_048_576, "refill_time": 1000 },
            "ops": { "size": 100, "refill_time": 1000 }
        }
    })
}

#[test]
fn firecracker_boots_the_root_disk_first_then_each_empty_slot_in_order() {
    for (slots, expected) in [
        (0, json!([root_drive()])),
        (1, json!([root_drive(), slot_drive(0)])),
        (
            8,
            json!([
                root_drive(),
                slot_drive(0),
                slot_drive(1),
                slot_drive(2),
                slot_drive(3),
                slot_drive(4),
                slot_drive(5),
                slot_drive(6),
                slot_drive(7)
            ]),
        ),
    ] {
        let mut config = firecracker_config(slots);
        assert_eq!(config["drives"], expected, "{slots} slots");
        // Slots change nothing but the drives list.
        config["drives"] = json!([root_drive()]);
        assert_eq!(config, firecracker_config(0), "{slots} slots");
        let args = config["boot-source"]["boot_args"].as_str().unwrap();
        assert!(args.contains("root=/dev/vda"));
    }
}

#[test]
fn default_slots_render_the_configuration_from_before_slots() {
    assert_eq!(EmptyDiskSlots::default().count(), 0);
    let text = configuration(RuntimeKind::Firecracker, &input()).unwrap();
    assert!(
        text.contains(r#""drives":[{"drive_id":"rootfs","is_read_only":false,"is_root_device":true,"path_on_host":"/rootfs.ext4","rate_limiter":{"bandwidth":{"refill_time":1000,"size":1048576},"ops":{"refill_time":1000,"size":100}}}]"#),
        "{text}"
    );
}

#[test]
fn empty_disk_slot_count_is_bounded() {
    assert_eq!(EmptyDiskSlots::MAX, 8);
    assert_eq!(EmptyDiskSlots::ALL, EmptyDiskSlots::new(8).unwrap());
    assert_eq!(EmptyDiskSlots::new(8).unwrap().slots().count(), 8);
    for count in [9, u8::MAX] {
        let error = EmptyDiskSlots::new(count).unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("{count} empty disk slots exceed the maximum of 8")
        );
        assert_eq!(EmptyDiskSlots::try_from(count), Err(error));
    }
    assert_eq!(
        serde_json::from_value::<EmptyDiskSlots>(json!(1)).unwrap(),
        EmptyDiskSlots::new(1).unwrap()
    );
    serde_json::from_value::<EmptyDiskSlots>(json!(9)).unwrap_err();
    let slot = EmptyDiskSlots::new(3).unwrap().slots().last().unwrap();
    assert_eq!(
        (slot.drive_id(), slot.file_name()),
        ("slot_2".into(), "slot_2.img".into())
    );
}

#[test]
fn other_runtimes_ignore_empty_disk_slots() {
    let mut boot = input();
    let unslotted = configuration(RuntimeKind::CloudHypervisor, &boot).unwrap();
    boot.empty_disk_slots = EmptyDiskSlots::ALL;
    assert_eq!(
        configuration(RuntimeKind::CloudHypervisor, &boot).unwrap(),
        unslotted
    );
    assert!(matches!(
        configuration(RuntimeKind::Gvisor, &boot),
        Err(BootConfigError::UnsupportedRuntime(RuntimeKind::Gvisor))
    ));
}

#[test]
fn cold_boot_empty_disk_slots_reads_back_what_was_rendered() {
    for slots in [0, 1, 8] {
        assert_eq!(
            cold_boot_empty_disk_slots(&firecracker_config(slots)).unwrap(),
            EmptyDiskSlots::new(slots).unwrap()
        );
    }
}

#[test]
fn cold_boot_empty_disk_slots_refuses_drives_it_did_not_render() {
    let config = firecracker_config(2);
    let mut nine = firecracker_config(8);
    nine["drives"].as_array_mut().unwrap().push(slot_drive(8));
    let mut cases = vec![(json!({}), "no drives"), (nine, "too many")];
    for (pointer, value) in [
        ("/drives", json!([])),
        ("/drives", json!("rootfs")),
        ("/drives/0/is_root_device", json!(false)),
        ("/drives/1/drive_id", json!("slot_1")),
        ("/drives/2/path_on_host", json!("/etc/shadow")),
        ("/drives/1/is_read_only", json!(true)),
        ("/drives/1/is_root_device", json!(true)),
        ("/drives/2/rate_limiter", json!({})),
    ] {
        let mut changed = config.clone();
        match changed.pointer_mut(pointer) {
            Some(field) => *field = value,
            None => changed["drives"][2]["rate_limiter"] = value,
        }
        cases.push((changed, pointer));
    }
    for (config, case) in cases {
        assert!(
            matches!(
                cold_boot_empty_disk_slots(&config),
                Err(BootConfigError::Invalid(_))
            ),
            "{case}: {config}"
        );
    }
}
