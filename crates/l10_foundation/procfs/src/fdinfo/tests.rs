use super::*;

#[test]
fn parses_fdinfo_mount_id() {
    let fdinfo = "pos:\t0\nflags:\t02100000\nmnt_id:\t1234\nino:\t257\n";
    assert_eq!(parse_fdinfo_mount_id(fdinfo), Some(1234));
    assert_eq!(parse_fdinfo_mount_id("pos:\t0\n"), None);
}
