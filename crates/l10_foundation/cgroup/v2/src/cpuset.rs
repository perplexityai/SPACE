//! Counts the CPUs in a CPU list file such as `cpuset.cpus.effective`.

use std::fs;

pub fn read_cpu_list_count(path: &str) -> Option<u32> {
    let contents = fs::read_to_string(path).ok()?;
    parse_cpu_list_count(contents.trim())
}

fn parse_cpu_list_count(value: &str) -> Option<u32> {
    if value.is_empty() {
        return None;
    }

    let mut count = 0u32;
    for part in value.split(',') {
        let part = part.trim();
        if part.is_empty() {
            return None;
        }
        if let Some((start, end)) = part.split_once('-') {
            let start = start.trim().parse::<u32>().ok()?;
            let end = end.trim().parse::<u32>().ok()?;
            if end < start {
                return None;
            }
            let range_count = end.checked_sub(start)?.checked_add(1)?;
            count = count.checked_add(range_count)?;
        } else {
            part.parse::<u32>().ok()?;
            count = count.checked_add(1)?;
        }
    }

    Some(count)
}

#[cfg(test)]
mod tests;
