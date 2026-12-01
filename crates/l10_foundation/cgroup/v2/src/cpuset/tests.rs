use super::*;

#[test]
fn cpu_list_counts_ranges_and_single_cpus() {
    assert_eq!(parse_cpu_list_count("0-3"), Some(4));
    assert_eq!(parse_cpu_list_count("0,2-3"), Some(3));
    assert_eq!(parse_cpu_list_count(""), None);
    assert_eq!(parse_cpu_list_count("3-1"), None);
    assert_eq!(parse_cpu_list_count("a"), None);
    assert_eq!(parse_cpu_list_count("0,,1"), None);
}

#[test]
fn cpu_list_file_with_trailing_newline_is_counted() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("cpuset.cpus.effective");
    fs::write(&path, "0-3\n").unwrap();
    assert_eq!(read_cpu_list_count(path.to_str().unwrap()), Some(4));
}
