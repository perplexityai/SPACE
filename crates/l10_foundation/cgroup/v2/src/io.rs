//! Parses a cgroup v2 `io.stat` file.

use std::io;
use std::path::Path;

/// The `rbytes` and `wbytes` of each device line of a cgroup's `io.stat`,
/// which covers the cgroup and its descendants. The kernel lists only devices
/// with nonzero counts and drops a device's line when the device is removed,
/// as device-mapper devices are at sandbox teardown, so a sum over the lines
/// is not monotonic; count growth with [`CgroupIoBytes::growth_since`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CgroupIoBytes {
    pub devices: Vec<DeviceIoBytes>,
}

/// One `io.stat` device line. A counter the line does not carry, or that
/// does not parse, is `None`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DeviceIoBytes {
    /// The `major:minor` field.
    pub device: String,
    pub read: Option<u64>,
    pub written: Option<u64>,
}

/// Bytes read and written between two `io.stat` readings.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CgroupIoGrowth {
    pub read: u64,
    pub written: u64,
}

impl CgroupIoBytes {
    pub fn parse(content: &str) -> Self {
        let devices = content
            .lines()
            .filter_map(|line| {
                let mut fields = line.split_whitespace();
                let device = fields.next()?.to_owned();
                let mut bytes = DeviceIoBytes {
                    device,
                    ..DeviceIoBytes::default()
                };
                for pair in fields {
                    let Some((name, value)) = pair.split_once('=') else {
                        continue;
                    };
                    match name {
                        "rbytes" => bytes.read = value.parse().ok(),
                        "wbytes" => bytes.written = value.parse().ok(),
                        _ => {}
                    }
                }
                Some(bytes)
            })
            .collect();
        Self { devices }
    }

    /// Bytes moved since `previous`, per device: a device in both readings
    /// adds its increase, and one whose count fell restarted (a new device
    /// reusing the number) and adds nothing, its new value being the next
    /// baseline. A device whose counter `previous` did not know (missing or
    /// malformed) also adds nothing: its current value becomes the baseline.
    /// A device missing from `previous` was first used since then, so it adds
    /// its whole count. A device that disappeared adds nothing and takes
    /// nothing away. With no `previous` reading there is no baseline, and
    /// nothing is counted.
    ///
    /// Devices are matched by number. A new device that takes a removed
    /// device's number between two readings is counted as that device, so
    /// growth is short by up to the smaller of the old device's last count
    /// and the new device's count.
    pub fn growth_since(&self, previous: Option<&Self>) -> CgroupIoGrowth {
        let Some(previous) = previous else {
            return CgroupIoGrowth::default();
        };
        self.growth_from(|device| previous.devices.iter().find(|p| p.device == device))
    }

    /// Every byte this reading lists, for a cgroup created since the
    /// previous reading.
    pub fn growth_from_zero(&self) -> CgroupIoGrowth {
        self.growth_from(|_| None)
    }

    fn growth_from<'a>(
        &self,
        previous: impl Fn(&str) -> Option<&'a DeviceIoBytes>,
    ) -> CgroupIoGrowth {
        let grew = |after: Option<u64>, before: Option<Option<u64>>| match (after, before) {
            // Unknown now, or unknown before: the current value is the next
            // baseline.
            (None, _) | (Some(_), Some(None)) => 0,
            // A device first used since `previous`.
            (Some(after), None) => after,
            (Some(after), Some(Some(before))) => after.saturating_sub(before),
        };
        self.devices
            .iter()
            .fold(CgroupIoGrowth::default(), |total, device| {
                let before = previous(&device.device);
                CgroupIoGrowth {
                    read: total
                        .read
                        .saturating_add(grew(device.read, before.map(|b| b.read))),
                    written: total
                        .written
                        .saturating_add(grew(device.written, before.map(|b| b.written))),
                }
            })
    }
}

/// Reads `io.stat` of the cgroup at `cgroup`. The file exists only when the
/// `io` controller is enabled for the cgroup, so a missing file is
/// `NotFound`.
pub fn read_cgroup_io_bytes(cgroup: &Path) -> io::Result<CgroupIoBytes> {
    std::fs::read_to_string(cgroup.join("io.stat")).map(|content| CgroupIoBytes::parse(&content))
}

/// The sum of one counter over the device lines of `io.stat`, such as
/// `259:0 rbytes=4096 wbytes=0 rios=1 wios=0 dbytes=0 dios=0`. The kernel
/// lists only devices the cgroup has used, so a file without device lines
/// reads as zero; a counter no device line carries is unknown. Stacked
/// block devices appear on separate lines and can be counted more than once.
pub fn io_stat_total(content: &str, key: &str) -> Option<u64> {
    let mut total = 0u64;
    let mut devices = 0;
    let mut carried = false;
    for line in content.lines() {
        let mut fields = line.split_whitespace();
        if fields.next().is_none() {
            continue;
        }
        devices += 1;
        let value = fields.find_map(|pair| {
            let (name, value) = pair.split_once('=')?;
            (name == key).then(|| value.parse::<u64>().ok()).flatten()
        });
        if let Some(value) = value {
            total = total.saturating_add(value);
            carried = true;
        }
    }
    (carried || devices == 0).then_some(total)
}

#[cfg(test)]
mod tests;
