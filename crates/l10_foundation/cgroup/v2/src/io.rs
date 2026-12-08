//! Parses a cgroup v2 `io.stat` file.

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
