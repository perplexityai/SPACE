//! Parses lines of `/proc/<pid>/maps`.

/// `MM:mm` device field of a `/proc/<pid>/maps` line (hex) and its path.
/// The path is trimmed, and empty when the line has none.
pub fn parse_maps_line(line: &str) -> Option<((u32, u32), &str)> {
    // address perms offset dev inode [path]
    let mut fields = line.splitn(6, ' ');
    let _address = fields.next()?;
    let _perms = fields.next()?;
    let _offset = fields.next()?;
    let (major, minor) = fields.next()?.split_once(':')?;
    let _inode = fields.next()?;
    let path = fields.next().unwrap_or("").trim();
    Some((
        (
            u32::from_str_radix(major, 16).ok()?,
            u32::from_str_radix(minor, 16).ok()?,
        ),
        path,
    ))
}

#[cfg(test)]
mod tests;
