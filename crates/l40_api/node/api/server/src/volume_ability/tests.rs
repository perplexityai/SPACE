use super::*;

#[test]
fn node_api_does_not_yet_serve_s3_volumes() {
    assert_eq!(
        report(),
        ReportVolumeCapabilityRequest {
            serves_s3_volumes: false,
        }
    );
}
