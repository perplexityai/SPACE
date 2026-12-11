use super::*;
use std::os::unix::fs::PermissionsExt;

fn names(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

#[test]
fn capabilities_line_parses_only_the_exact_contract() {
    assert_eq!(
        parse_capabilities_line(b"{\"capabilities\":[]}\n"),
        Some(names(&[]))
    );
    assert_eq!(
        parse_capabilities_line(b"{\"capabilities\":[\"egress_forward_rules\"]}"),
        Some(names(&["egress_forward_rules"]))
    );
    for rejected in [
        &b""[..],
        b"not json",
        b"{\"capabilities\":[],\"extra\":1}",
        b"{\"capabilities\":\"egress_forward_rules\"}",
        b"{\"capabilities\":[1]}",
        b"{\"capabilities\":[]}\n{\"capabilities\":[]}\n",
    ] {
        assert_eq!(
            parse_capabilities_line(rejected),
            None,
            "accepted {:?}",
            String::from_utf8_lossy(rejected)
        );
    }
}

/// An executable shell script in `dir` that runs `body`.
fn script(dir: &tempfile::TempDir, body: &str) -> std::path::PathBuf {
    let path = dir.path().join("space-netgtw-svc");
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

#[tokio::test]
async fn probe_reads_a_good_answer() {
    let dir = tempfile::tempdir().unwrap();
    let program = script(
        &dir,
        r#"[ "$1" = "--print-capabilities" ] && [ $# -eq 1 ] || exit 2
echo '{"capabilities":["egress_forward_rules"]}'"#,
    );
    assert_eq!(
        probe_capabilities(&program).await,
        Some(names(&["egress_forward_rules"]))
    );
}

#[tokio::test]
async fn probe_failures_mean_no_capabilities() {
    let dir = tempfile::tempdir().unwrap();
    for body in [
        "exit 1",
        "echo '{\"capabilities\":[]}'; exit 3",
        "head -c 5000 /dev/zero | tr '\\0' 'a'",
        "echo garbage",
    ] {
        let program = script(&dir, body);
        assert_eq!(
            probe_capabilities(&program).await,
            None,
            "accepted {body:?}"
        );
    }
    assert_eq!(probe_capabilities(&dir.path().join("missing")).await, None);
}

#[tokio::test]
async fn probe_gives_up_on_a_hung_binary() {
    let dir = tempfile::tempdir().unwrap();
    let program = script(&dir, "sleep 30");
    let started = std::time::Instant::now();
    assert_eq!(probe_capabilities(&program).await, None);
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}
