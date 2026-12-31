use std::path::PathBuf;
use std::process::Command;

fn gateway_binary() -> PathBuf {
    std::env::var_os("NEXTEST_BIN_EXE_space-netgtw-svc")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_space-netgtw-svc")))
}

#[test]
fn retired_tls_interception_mode_is_rejected() {
    let output = Command::new(gateway_binary())
        .args(["--tls-interception-mode", "off", "--version"])
        .output()
        .expect("run space-netgtw-svc");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "retired flag was accepted");
    assert!(
        stderr.contains("unexpected argument '--tls-interception-mode'"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn print_capabilities_answers_before_any_setup() {
    let output = Command::new(gateway_binary())
        .arg("--print-capabilities")
        .output()
        .expect("run space-netgtw-svc");

    assert!(output.status.success(), "probe failed: {output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"capabilities\":[]}\n"
    );
    assert!(
        output.stderr.is_empty(),
        "probe wrote to stderr: {output:?}"
    );
}

/// The probe answers from static build data, so it must not depend on the
/// async runtime starting: a runtime that cannot start makes the service path
/// fail, never the probe.
#[test]
fn print_capabilities_answers_without_starting_the_runtime() {
    let output = Command::new(gateway_binary())
        .arg("--print-capabilities")
        .env("TOKIO_WORKER_THREADS", "0")
        .output()
        .expect("run space-netgtw-svc");

    assert!(output.status.success(), "probe failed: {output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"capabilities\":[]}\n"
    );
    assert!(
        output.stderr.is_empty(),
        "probe wrote to stderr: {output:?}"
    );
}

#[test]
fn print_capabilities_with_other_arguments_is_not_the_probe() {
    let output = Command::new(gateway_binary())
        .args(["--print-capabilities", "--socket", "/tmp/x"])
        .output()
        .expect("run space-netgtw-svc");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "probe flag mixed with others was accepted"
    );
    assert!(
        stderr.contains("unexpected argument '--print-capabilities'"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn invalid_upstream_proxy_stops_startup_without_printing_the_value() {
    let output = Command::new(gateway_binary())
        .args([
            "--socket",
            "/nonexistent/net-gateway.sock",
            "--sandbox-id",
            "00000000-0000-4000-8000-000000000000",
        ])
        .env(
            "SPACE_NET_GATEWAY_UPSTREAM_PROXY",
            "http://user:hunter2@192.0.2.10:3128",
        )
        .output()
        .expect("run space-netgtw-svc");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "invalid proxy was accepted");
    assert!(
        stderr.contains("invalid SPACE_NET_GATEWAY_UPSTREAM_PROXY")
            && stderr.contains("must not contain credentials"),
        "unexpected stderr: {stderr}"
    );
    assert!(
        !stderr.contains("hunter2"),
        "stderr leaked the value: {stderr}"
    );
}

#[test]
fn upstream_proxy_hostname_resolving_to_reserved_ip_stops_startup() {
    let output = Command::new(gateway_binary())
        .args([
            "--socket",
            "/nonexistent/net-gateway.sock",
            "--sandbox-id",
            "00000000-0000-4000-8000-000000000000",
        ])
        .env("SPACE_NET_GATEWAY_UPSTREAM_PROXY", "http://localhost:3128")
        .output()
        .expect("run space-netgtw-svc");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "reserved hostname proxy started");
    assert!(
        stderr.contains("SPACE_NET_GATEWAY_UPSTREAM_PROXY")
            && stderr.contains("cannot be an upstream proxy address"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn unresolvable_upstream_proxy_hostname_stops_startup() {
    let output = Command::new(gateway_binary())
        .args([
            "--socket",
            "/nonexistent/net-gateway.sock",
            "--sandbox-id",
            "00000000-0000-4000-8000-000000000000",
        ])
        .env(
            "SPACE_NET_GATEWAY_UPSTREAM_PROXY",
            "http://nonexistent.invalid:3128",
        )
        .output()
        .expect("run space-netgtw-svc");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "unresolvable hostname proxy started"
    );
    assert!(
        stderr.contains("SPACE_NET_GATEWAY_UPSTREAM_PROXY") && stderr.contains("failed to resolve"),
        "unexpected stderr: {stderr}"
    );
}
