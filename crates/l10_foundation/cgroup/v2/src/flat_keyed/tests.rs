use super::*;

#[test]
fn memory_stat_keys_match_whole_names_and_missing_keys_are_unknown() {
    let stat = "anon 1048576\nfile 2097152\nfile_mapped 7\nfile_dirty 4096\n\
                file_writeback 0\nfile_thp 0\n";
    assert_eq!(keyed_u64(stat, "file"), Some(2_097_152));
    assert_eq!(keyed_u64(stat, "file_dirty"), Some(4096));
    assert_eq!(keyed_u64(stat, "file_writeback"), Some(0));
    // An older kernel without the writeback breakdown.
    let stat = "anon 1048576\nfile 2097152\n";
    assert_eq!(keyed_u64(stat, "file_dirty"), None);
    assert_eq!(keyed_u64(stat, "file_writeback"), None);
}
