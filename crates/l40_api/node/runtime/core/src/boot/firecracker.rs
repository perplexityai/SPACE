use super::{BootConfigError, EmptyDiskSlots, GuestBoot, object};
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
        ("drives", json!(drives(drive, input.empty_disk_slots))),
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

/// The root disk, then each empty slot in order. Firecracker attaches the root
/// device first and the others in list order, so the root stays `/dev/vda`.
/// Slots have no rate limiter: a zero-capacity disk carries no I/O.
fn drives(root: serde_json::Map<String, Value>, slots: EmptyDiskSlots) -> Vec<Value> {
    std::iter::once(Value::Object(root))
        .chain(slots.slots().map(|slot| {
            json!({
                "drive_id": slot.drive_id(),
                "path_on_host": format!("/{}", slot.file_name()),
                "is_root_device": false,
                "is_read_only": false,
            })
        }))
        .collect()
}

/// The empty slots a rendered cold-boot configuration declares, so the node
/// stages exactly their backing files. Every drive after the root disk must be
/// the next slot exactly as [`configuration`] renders it.
pub fn cold_boot_empty_disk_slots(config: &Value) -> Result<EmptyDiskSlots, BootConfigError> {
    let listed = config
        .get("drives")
        .and_then(Value::as_array)
        .ok_or(BootConfigError::Invalid(
            "Firecracker configuration has no drives",
        ))?;
    let Some((root, rest)) = listed.split_first() else {
        return Err(BootConfigError::Invalid(
            "Firecracker configuration has no drives",
        ));
    };
    if root.get("is_root_device") != Some(&json!(true)) {
        return Err(BootConfigError::Invalid("first drive is not the root disk"));
    }
    let count = u8::try_from(rest.len())
        .ok()
        .and_then(|count| EmptyDiskSlots::new(count).ok())
        .ok_or(BootConfigError::Invalid("too many empty disk slots"))?;
    let expected = drives(serde_json::Map::new(), count);
    if rest.iter().ne(expected.iter().skip(1)) {
        return Err(BootConfigError::Invalid(
            "unexpected drive after the root disk",
        ));
    }
    Ok(count)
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
