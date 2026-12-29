use pplx_space_sbx_mgr_client::{
    operations::DiscoverResponse,
    platform::{GuestOs, GuestPlatformDescriptor},
};

use super::launch_context;

// The public names for what the guest reports: its operating system by name
// and the retention as a compact duration. A report without its platform is
// not answered as a context with an unknown system.
#[test]
fn a_guest_report_reads_as_the_public_launch_context() {
    let report = DiscoverResponse {
        architecture: "aarch64".to_string(),
        home_directory: "/home/user".to_string(),
        default_working_directory: "/workspace".to_string(),
        login_shell: Some("/bin/bash".to_string()),
        output_retention: Some(prost_types::Duration {
            seconds: 900,
            nanos: 0,
        }),
        platform: Some(GuestPlatformDescriptor {
            os: GuestOs::Linux as i32,
            ..Default::default()
        }),
    };
    let context = launch_context(report.clone()).expect("a complete report");
    assert_eq!(
        serde_json::to_value(context).unwrap(),
        serde_json::json!({
            "os": "linux",
            "architecture": "aarch64",
            "home_directory": "/home/user",
            "working_directory": "/workspace",
            "login_shell": "/bin/bash",
            "output_retention": "15m",
        })
    );
    launch_context(DiscoverResponse {
        platform: None,
        ..report
    })
    .expect_err("a report without its platform");
}
