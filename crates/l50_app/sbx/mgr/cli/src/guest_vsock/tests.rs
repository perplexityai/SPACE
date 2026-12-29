use super::*;

const ID: &str = "00000000-0000-7000-8000-000000000001";

#[test]
fn only_the_sandboxes_vm_cgroup_holds_its_vmm() {
    for (path, expected) in [
        (format!("/space/{ID}"), true),
        (format!("/../../../space/{ID}"), true),
        (format!("/space/sbx-{ID}"), false),
        ("/space/00000000-0000-7000-8000-000000000002".into(), false),
        (format!("/space/{ID}/child"), false),
        ("/".into(), false),
    ] {
        assert_eq!(
            in_vm_cgroup(&format!("0::{path}\n"), ID.parse().unwrap()),
            expected,
            "{path}"
        );
    }
}

/// This process holds the socket, and it is in no sandbox's VM cgroup.
#[tokio::test]
async fn refuses_a_peer_outside_the_vm_cgroup() {
    let (stream, _peer) = UnixStream::pair().unwrap();
    assert!(require_vmm(&stream, ID.parse().unwrap()).is_err());
}
