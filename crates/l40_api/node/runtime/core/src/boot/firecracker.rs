use super::{EmptyDiskSlot, GuestBoot, object};
use pplx_space_execution_spec::{BalloonConfig, BalloonMode, RateLimiter};
use pplx_space_firecracker_api::FirecrackerBalloon;
use serde_json::{Value, json};

/// Firecracker's own default boot arguments keep the guest from probing its
/// emulated i8042 for a mouse port, a multiplexer and LED control, which
/// stalls boot for about half a second. The keyboard still registers, so
/// `reboot=k` and Ctrl-Alt-Del keep working.
const X86_I8042_BOOT_ARGS: &str = " i8042.noaux i8042.nomux i8042.dumbkbd";

pub(super) fn configuration(input: &GuestBoot<'_>) -> Value {
    let uart = format!(" 8250.nr_uarts={}", u8::from(input.console));
    let devices = if input.guest.architecture == super::Arch::X86_64 {
        format!("pci=off{X86_I8042_BOOT_ARGS}")
    } else {
        "pci=off".to_string()
    };
    let mut drive = object([
        ("drive_id", json!("rootfs")),
        ("path_on_host", json!("/rootfs.ext4")),
        ("is_root_device", json!(true)),
        ("is_read_only", json!(false)),
    ]);
    if let Some(rate) = input.disk_rate {
        drive.insert("rate_limiter".into(), super::token_buckets(&rate));
    }
    // The slots follow the root disk in index order, so a slot's place
    // among the guest's drives depends only on its index.
    let drives: Vec<Value> = std::iter::once(Value::Object(drive))
        .chain(
            input
                .empty_disk_slots
                .slots()
                .map(|slot| empty_disk_slot(slot, input.disk_rate)),
        )
        .collect();
    let mut net = object([
        (
            "iface_id",
            json!(pplx_space_net_common::guest_link::PRIMARY_INTERFACE),
        ),
        ("guest_mac", json!(input.mac)),
        ("host_dev_name", json!(input.tap)),
    ]);
    if let Some(rate) = input.network_rate {
        net.insert("rx_rate_limiter".into(), super::token_buckets(&rate));
        net.insert("tx_rate_limiter".into(), super::token_buckets(&rate));
    }
    let mut machine = object([
        ("vcpu_count", json!(input.cpus.get())),
        ("mem_size_mib", json!(input.memory_mib.get())),
        ("smt", json!(false)),
    ]);
    if input.huge_pages {
        machine.insert("huge_pages".into(), json!("2M"));
    }
    let mut config = object([
        (
            "boot-source",
            json!({"kernel_image_path": "/vmlinux.bin", "boot_args": super::command_line(input, &devices, &uart, "ttyS0")}),
        ),
        ("drives", Value::Array(drives)),
        ("machine-config", json!(machine)),
        ("network-interfaces", json!([net])),
        (
            "vsock",
            json!({"guest_cid": input.guest_cid.get(), "uds_path": "/v.sock"}),
        ),
    ]);
    if let Some(balloon) = input.balloon {
        config.insert("balloon".into(), balloon_json(balloon));
    }
    Value::Object(config)
}

/// A slot's placeholder drive. It is writable because Firecracker fixes a
/// drive's read-only flag at boot. It takes the root disk's rate limiter
/// because a drive keeps its limiter when the file behind it changes: a disk
/// that takes the slot later is limited from its first request.
fn empty_disk_slot(slot: EmptyDiskSlot, rate: Option<RateLimiter>) -> Value {
    let mut drive = object([
        ("drive_id", json!(slot.drive_id())),
        ("path_on_host", json!(slot.jailed_path())),
        ("is_root_device", json!(false)),
        ("is_read_only", json!(false)),
    ]);
    if let Some(rate) = rate {
        drive.insert("rate_limiter".into(), super::token_buckets(&rate));
    }
    Value::Object(drive)
}

/// A Firecracker `rate_limiter` object, as a drive or network interface
/// takes it at boot or in a PATCH.
pub fn rate_limiter_json(limiter: &RateLimiter) -> Value {
    super::token_buckets(limiter)
}

/// A Firecracker `balloon` device object, as the VM configuration takes it
/// at boot. Field names follow Firecracker's `BalloonDeviceConfig`, which
/// rejects unknown fields.
pub fn balloon_json(config: BalloonConfig) -> Value {
    json!({
        "amount_mib": config.amount_mib(),
        "deflate_on_oom": config.deflate_on_oom(),
        "stats_polling_interval_s": config.stats_polling_interval_s(),
        "free_page_hinting": config.free_page_hinting(),
        "free_page_reporting": config.free_page_reporting()
    })
}

/// The SPACE balloon mode that renders this device. SPACE enables one
/// feature per device; a device with none is a plain inflation balloon.
pub const fn balloon_mode(balloon: FirecrackerBalloon) -> BalloonMode {
    if balloon.free_page_hinting {
        BalloonMode::FreePageHinting
    } else if balloon.free_page_reporting {
        BalloonMode::FreePageReporting
    } else {
        BalloonMode::Inflate
    }
}
