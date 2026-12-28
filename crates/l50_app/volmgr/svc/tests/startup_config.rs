use std::path::PathBuf;
use std::process::Command;

fn space_volmgr_svc_path() -> PathBuf {
    std::env::var_os("NEXTEST_BIN_EXE_space-volmgr-svc")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_space-volmgr-svc")))
}

/// The service with no volume settings inherited from the caller.
fn space_volmgr_svc() -> Command {
    let mut command = Command::new(space_volmgr_svc_path());
    if cfg!(target_os = "macos") {
        command.env("SSL_CERT_FILE", "/etc/ssl/cert.pem");
    }
    for name in [
        "SPACE_VOLUME_BUCKET",
        "SPACE_VOLUME_KEY_PREFIX",
        "SPACE_VOLUME_REGION",
        "SPACE_CREDMGR_VOLUME_ROLE_ARN",
        "SPACE_SNAPSHOT_BUCKET",
        "SPACE_VOLUME_STREAM_PUSH_BUFFER_BUDGET_BYTES",
    ] {
        command.env_remove(name);
    }
    command
}

#[test]
fn duplicate_pull_priority_bands_return_a_configuration_error() {
    let tempdir = std::env::temp_dir().join(format!(
        "space-volmgr-startup-config-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&tempdir);
    std::fs::create_dir(&tempdir).unwrap();
    let socket = tempdir.join("volmgr.sock");
    let db = tempdir.join("volmgr.db");
    let staging = tempdir.join("staging");
    let output = space_volmgr_svc()
        .args([
            "--socket",
            socket.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--staging-dir",
            staging.to_str().unwrap(),
            "--pull-priority-band",
            "100:4:8",
            "--pull-priority-band",
            "100:2:4",
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    std::fs::remove_dir_all(tempdir).unwrap();

    assert!(!output.status.success());
    assert!(
        stderr.contains("duplicate pull priority band minimum 100"),
        "unexpected stderr: {stderr}"
    );
    assert!(
        !stderr.contains("panicked at"),
        "unexpected panic: {stderr}"
    );
}

/// A start that ends at the configuration error above unless the volume
/// settings are refused first.
fn volume_start(environment: &[(&str, &str)]) -> Command {
    let directory = std::env::temp_dir().join(format!(
        "space-volmgr-volume-settings-{}-{}",
        std::process::id(),
        environment.len()
    ));
    let mut command = space_volmgr_svc();
    command
        .envs(environment.iter().copied())
        .arg("--socket")
        .arg(directory.join("volmgr.sock"))
        .arg("--db")
        .arg(directory.join("volmgr.db"))
        .arg("--staging-dir")
        .arg(directory.join("staging"))
        .args(["--pull-priority-band", "100:4:8"])
        .args(["--pull-priority-band", "100:2:4"]);
    command
}

#[test]
fn a_volume_bucket_that_is_the_snapshots_bucket_stops_the_start() {
    let output = volume_start(&[
        ("SPACE_VOLUME_BUCKET", "shared"),
        ("SPACE_SNAPSHOT_BUCKET", "shared"),
    ])
    .output()
    .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(
        stderr.contains("SPACE_VOLUME_BUCKET and SPACE_SNAPSHOT_BUCKET both name shared"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn volumes_without_a_snapshots_bucket_stop_the_start() {
    let output = volume_start(&[("SPACE_VOLUME_BUCKET", "volumes")])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(
        stderr.contains("SPACE_SNAPSHOT_BUCKET must be set"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn volumes_off_or_in_their_own_bucket_reach_the_next_check() {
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
            ("SPACE_VOLUME_REGION", "region"),
            ("SPACE_SNAPSHOT_BUCKET", "snapshots"),
        ],
    ] {
        let output = volume_start(environment).output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        assert!(
            stderr.contains("duplicate pull priority band minimum 100"),
            "{environment:?}: unexpected stderr: {stderr}"
        );
    }
}

#[test]
fn the_credential_probe_does_not_read_the_volume_settings() {
    let output = volume_start(&[
        ("SPACE_VOLUME_BUCKET", "shared"),
        ("SPACE_SNAPSHOT_BUCKET", "shared"),
        ("SPACE_CREDMGR_ENDPOINT", "unix://"),
    ])
    .arg("--check-volume-credentials")
    .output()
    .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(
        stderr.contains("SPACE_CREDMGR_ENDPOINT"),
        "unexpected stderr: {stderr}"
    );
    assert!(
        !stderr.contains("SPACE_VOLUME_BUCKET"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn volumes_missing_a_setting_stop_the_start() {
    for missing in [
        "SPACE_VOLUME_BUCKET",
        "SPACE_VOLUME_KEY_PREFIX",
        "SPACE_VOLUME_REGION",
    ] {
        let mut environment = vec![
            ("SPACE_VOLUME_BUCKET", "volumes"),
            ("SPACE_VOLUME_KEY_PREFIX", "prefix"),
            ("SPACE_VOLUME_REGION", "region"),
            ("SPACE_SNAPSHOT_BUCKET", "snapshots"),
        ];
        environment.retain(|(name, _)| *name != missing);
        let output = volume_start(&environment).output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        assert!(
            stderr.contains(&format!("volumes are on, so {missing} must be set")),
            "{missing}: {stderr}"
        );
    }
}
