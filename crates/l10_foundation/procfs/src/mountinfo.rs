//! Parses `/proc/<pid>/mountinfo` dumps and their lines.

use std::path::Path;

/// Parse a dm `major:minor` device reference — the form `dmsetup table` and
/// `dmsetup info -c -o major,minor` print — into numbers. Numeric, not
/// string, comparison: column padding and leading zeros must not make one
/// device look like two. Mountinfo field 3 has the same form.
pub fn parse_device_numbers(raw: &str) -> Option<(u32, u32)> {
    let (major, minor) = raw.trim().split_once(':')?;
    Some((major.trim().parse().ok()?, minor.trim().parse().ok()?))
}

/// The fields of one mountinfo line that `parse_mountinfo_line` returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountLine<'a> {
    pub id: u64,
    pub numbers: Option<(u32, u32)>,
    pub point: &'a str,
    pub source: &'a str,
}

/// The mount ID (field 1), `major:minor` (field 3, `None` when it does not
/// parse), mount point (field 5) and mount source of one mountinfo line, as
/// written. `None` when the line lacks one of them or its mount ID is not a
/// number.
pub fn parse_mountinfo_line(line: &str) -> Option<MountLine<'_>> {
    let (head, tail) = line.split_once(" - ")?;
    let mut fields = head.split_whitespace();
    let id = fields.next()?.parse().ok()?;
    let numbers = parse_device_numbers(fields.nth(1)?);
    let point = fields.nth(1)?;
    let source = tail.split_whitespace().nth(1)?;
    Some(MountLine {
        id,
        numbers,
        point,
        source,
    })
}

/// Does any line of a mountinfo dump have `dir` as its mount point (field
/// 5)? A mount stacked under the visible one counts.
pub fn mountpoint_is_present(mountinfo: &str, dir: &Path) -> bool {
    let dir = dir.to_string_lossy();
    mountinfo.lines().any(|line| {
        line.split(" - ")
            .next()
            .and_then(|head| head.split_whitespace().nth(4))
            == Some(dir.as_ref())
    })
}

/// Mountpoints whose mount source is `device`, from a mountinfo dump,
/// latest-mounted first so unmounting in order unwinds binds before the
/// origin mount.
/// Matching is by device identity — mountinfo's `major:minor` field — because
/// the recorded source string may be spelled `/dev/dm-N`; the `/dev/mapper`
/// path match remains as a fallback when the numbers could not be resolved.
/// When `device` is a `/dev/mapper/` path, `majmin` also matches a source
/// spelled `/dev/dm-<minor>`.
pub fn mountpoints_of_device(
    mountinfo: &str,
    device: &str,
    majmin: Option<(u32, u32)>,
) -> Vec<String> {
    // btrfs uses an anonymous superblock device. Preserve the kernel dm-N
    // source alias even when there is no udev-created node to stat.
    let dm_source = majmin
        .filter(|_| device.starts_with("/dev/mapper/"))
        .map(|(_, minor)| format!("/dev/dm-{minor}"));
    let majmin = majmin.map(|(major, minor)| format!("{major}:{minor}"));
    let mut points: Vec<String> = mountinfo
        .lines()
        .filter_map(|line| {
            let (head, tail) = line.split_once(" - ")?;
            let mut fields = head.split_whitespace();
            let numbers = fields.nth(2)?;
            let mount_point = fields.nth(1)?;
            let source = tail.split_whitespace().nth(1)?;
            (majmin.as_deref() == Some(numbers)
                || dm_source.as_deref() == Some(source)
                || source == device)
                .then(|| mount_point.to_string())
        })
        .collect();
    points.reverse();
    points
}

/// major:minor of the visible mount at `dir` (mountinfo field 3).
/// Of the lines for `dir` whose field 3 parses, the last wins.
pub fn mount_device_numbers(mountinfo: &str, dir: &str) -> Option<(u32, u32)> {
    mountinfo
        .lines()
        .filter_map(|line| {
            let head = line.split(" - ").next()?;
            let mut fields = head.split_whitespace();
            let numbers = fields.nth(2)?;
            let mount_point = fields.nth(1)?;
            (mount_point == dir).then(|| parse_device_numbers(numbers))?
        })
        .next_back()
}

/// Does mountinfo show the superblock of the visible mount at `point` as
/// read-only? This is the superblock options field (after the source), not
/// the per-mount options, which a remount without `bind` doesn't change.
/// The last line for `point` decides; `false` when no line names it.
pub fn superblock_read_only(mountinfo: &str, point: &str) -> bool {
    mountinfo
        .lines()
        .filter_map(|line| {
            let (head, tail) = line.split_once(" - ")?;
            (head.split_whitespace().nth(4)? == point).then_some(tail)
        })
        .next_back()
        .and_then(|tail| tail.split_whitespace().nth(2))
        .is_some_and(|options| options.split(',').any(|option| option == "ro"))
}

#[cfg(test)]
mod tests;
