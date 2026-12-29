#![cfg(test)]

//! The peer-process check-mode switch is validated at startup for every
//! role: a set-but-unrecognized value must fail the process before role
//! dispatch, so an agent pod with a typo'd value cannot start green and
//! silently evaluate nothing.

use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn run_role_with_bad_mode(role: &str) -> (bool, String) {
    run_role(role, &[])
}

/// The bad check mode ends every start, so none of these can serve or hang.
fn run_role(role: &str, environment: &[(&str, &str)]) -> (bool, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_space-credmgr-svc"));
    for name in [
        "SPACE_VOLUME_BUCKET",
        "SPACE_VOLUME_KEY_PREFIX",
        "SPACE_VOLUME_REGION",
        "SPACE_CREDMGR_VOLUME_ROLE_ARN",
        "SPACE_SNAPSHOT_BUCKET",
    ] {
        command.env_remove(name);
    }
    let mut child = command
        .envs(environment.iter().copied())
        .args(["--role", role])
        .env("SPACE_UDS_PEER_PROCESS_CHECK", "enfroce")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn space-credmgr-svc");

    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll child") {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "space-credmgr-svc --role {role} did not exit within 60s; \
                 a bad check-mode value must fail startup"
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    };

    let mut output = String::new();
    if let Some(mut stdout) = child.stdout.take() {
        let _ = stdout.read_to_string(&mut output);
    }
    if let Some(mut stderr) = child.stderr.take() {
        let _ = stderr.read_to_string(&mut output);
    }
    (status.success(), output)
}

#[test]
fn agent_role_rejects_an_unparseable_check_mode() {
    let (success, output) = run_role_with_bad_mode("agent");
    assert!(!success, "startup must fail on a typo'd mode: {output}");
    assert!(
        output.contains("SPACE_UDS_PEER_PROCESS_CHECK"),
        "the failure must name the mis-set switch, not an unrelated later error: {output}"
    );
}

#[test]
fn authority_role_rejects_an_unparseable_check_mode() {
    let (success, output) = run_role_with_bad_mode("authority");
    assert!(!success, "startup must fail on a typo'd mode: {output}");
    assert!(
        output.contains("SPACE_UDS_PEER_PROCESS_CHECK"),
        "the failure must name the mis-set switch, not an unrelated later error: {output}"
    );
}

const SHARED_BUCKET: [(&str, &str); 2] = [
    ("SPACE_VOLUME_BUCKET", "shared"),
    ("SPACE_SNAPSHOT_BUCKET", "shared"),
];

#[test]
fn authority_refuses_a_volume_bucket_that_is_the_snapshots_bucket() {
    let (success, output) = run_role("authority", &SHARED_BUCKET);
    assert!(!success, "{output}");
    assert!(
        output.contains("SPACE_VOLUME_BUCKET and SPACE_SNAPSHOT_BUCKET both name shared"),
        "{output}"
    );
}

#[test]
fn authority_refuses_volumes_without_a_snapshots_bucket() {
    let (success, output) = run_role("authority", &[("SPACE_CREDMGR_VOLUME_ROLE_ARN", "role")]);
    assert!(!success, "{output}");
    assert!(
        output.contains("SPACE_SNAPSHOT_BUCKET must be set"),
        "{output}"
    );
}

#[test]
fn the_node_agent_does_not_read_the_volume_settings() {
    let (success, output) = run_role("agent", &SHARED_BUCKET);
    assert!(!success, "{output}");
    assert!(output.contains("SPACE_UDS_PEER_PROCESS_CHECK"), "{output}");
    assert!(!output.contains("SPACE_VOLUME_BUCKET"), "{output}");
}

#[test]
fn an_authority_with_volumes_off_or_in_their_own_bucket_reaches_the_next_check() {
    for environment in [
        &[][..],
        &[("SPACE_SNAPSHOT_BUCKET", "snapshots")],
        &[
            ("SPACE_VOLUME_BUCKET", ""),
            ("SPACE_VOLUME_KEY_PREFIX", "  "),
            ("SPACE_VOLUME_REGION", ""),
            ("SPACE_CREDMGR_VOLUME_ROLE_ARN", "  "),
        ],
        &[
            ("SPACE_VOLUME_BUCKET", "volumes"),
            ("SPACE_VOLUME_KEY_PREFIX", "prefix"),
            ("SPACE_CREDMGR_VOLUME_ROLE_ARN", "role"),
            ("SPACE_SNAPSHOT_BUCKET", "snapshots"),
        ],
    ] {
        let (success, output) = run_role("authority", environment);
        assert!(!success, "{environment:?}: {output}");
        assert!(
            output.contains("SPACE_UDS_PEER_PROCESS_CHECK"),
            "{environment:?}: {output}"
        );
    }
}

#[test]
fn an_authority_with_volumes_missing_a_setting_stops_the_start() {
    for missing in [
        "SPACE_VOLUME_BUCKET",
        "SPACE_VOLUME_KEY_PREFIX",
        "SPACE_CREDMGR_VOLUME_ROLE_ARN",
    ] {
        let mut environment = vec![
            ("SPACE_VOLUME_BUCKET", "volumes"),
            ("SPACE_VOLUME_KEY_PREFIX", "prefix"),
            ("SPACE_CREDMGR_VOLUME_ROLE_ARN", "role"),
            ("SPACE_SNAPSHOT_BUCKET", "snapshots"),
        ];
        environment.retain(|(name, _)| *name != missing);
        let (success, stderr) = run_role("authority", &environment);
        assert!(!success, "{stderr}");
        assert!(
            stderr.contains(&format!("volumes are on, so {missing} must be set")),
            "{missing}: {stderr}"
        );
    }
}
