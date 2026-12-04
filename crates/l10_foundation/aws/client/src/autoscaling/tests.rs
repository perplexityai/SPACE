use http::StatusCode;

use super::*;
use crate::query::QueryResponse;
use crate::query::test_support::{RecordingTransport, credentials_provider, parse_body};

#[tokio::test]
async fn terminate_instance_request_preserves_decrement_flag() {
    let transport = RecordingTransport::new(vec![QueryResponse::new(
        StatusCode::OK,
        r#"<TerminateInstanceInAutoScalingGroupResponse/>"#,
    )]);
    let client = Client::with_transport("us-west-2", credentials_provider(), transport.clone());

    client
        .terminate_instance_in_auto_scaling_group("i-abc123", false)
        .await
        .unwrap();

    let requests = transport.requests();
    assert_eq!(requests.len(), 1);
    let body = parse_body(&requests[0].body);
    assert_eq!(body["Action"], TERMINATE_INSTANCE_ACTION);
    assert_eq!(body["Version"], AUTOSCALING_API_VERSION);
    assert_eq!(body["InstanceId"], "i-abc123");
    assert_eq!(body["ShouldDecrementDesiredCapacity"], "false");
}

#[tokio::test]
async fn terminate_error_response_includes_code_and_message() {
    let transport = RecordingTransport::new(vec![QueryResponse::new(
        StatusCode::BAD_REQUEST,
        r#"
<ErrorResponse>
<Error>
<Code>ValidationError</Code>
<Message>instance is not in an Auto Scaling group</Message>
</Error>
</ErrorResponse>
"#,
    )]);
    let client = Client::with_transport("us-west-2", credentials_provider(), transport);

    let err = client
        .terminate_instance_in_auto_scaling_group("i-missing", true)
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("ValidationError"));
    assert!(msg.contains("instance is not in an Auto Scaling group"));
}

#[tokio::test]
async fn describe_one_instance_decodes_complete_evidence() {
    let response = describe_response(
        "<AutoScalingInstances><member><InstanceId>i-1234567890abcdef0</InstanceId>\
         <LifecycleState>Terminating:Wait</LifecycleState>\
         <AutoScalingGroupName>workers&amp;batch</AutoScalingGroupName>\
         </member></AutoScalingInstances><NextToken/>",
    );
    let transport = RecordingTransport::new(vec![QueryResponse::new(StatusCode::OK, response)]);
    let client = Client::with_transport("us-west-2", credentials_provider(), transport.clone());

    assert_eq!(
        client
            .describe_auto_scaling_instance(INSTANCE)
            .await
            .unwrap(),
        Some(LifecycleState::TerminatingWait)
    );
    let requests = transport.requests();
    assert_eq!(requests.len(), 1);
    let body = parse_body(&requests[0].body);
    assert_eq!(body["Action"], "DescribeAutoScalingInstances");
    assert_eq!(body["Version"], AUTOSCALING_API_VERSION);
    assert_eq!(body["InstanceIds.member.1"], INSTANCE);
    assert_eq!(body.len(), 3);
}

const INSTANCE: &str = "i-1234567890abcdef0";
const MEMBER: &str = "<member><InstanceId>i-1234567890abcdef0</InstanceId><LifecycleState>InService</LifecycleState></member>";

fn describe_response(contents: &str) -> String {
    format!(
        r#"<DescribeAutoScalingInstancesResponse xmlns="https://autoscaling.amazonaws.com/doc/2011-01-01/"><DescribeAutoScalingInstancesResult>{contents}</DescribeAutoScalingInstancesResult><ResponseMetadata><RequestId>example</RequestId></ResponseMetadata></DescribeAutoScalingInstancesResponse>"#
    )
}

#[test]
fn describe_returns_none_for_empty_membership() {
    let response = describe_response("<AutoScalingInstances/><NextToken></NextToken>");
    assert_eq!(parse_instance_lifecycle(&response, INSTANCE).unwrap(), None);
}

#[test]
fn describe_rejects_incomplete_or_ambiguous_evidence() {
    let instances =
        |members: &str| format!("<AutoScalingInstances>{members}</AutoScalingInstances>");
    for (case, body) in [
        (
            "no result",
            "<DescribeAutoScalingInstancesResponse/>".into(),
        ),
        ("no instances", describe_response("")),
        (
            "two members",
            describe_response(&instances(&format!("{MEMBER}{MEMBER}"))),
        ),
        (
            "wrong ID",
            describe_response(&instances(&MEMBER.replace(INSTANCE, "i-other"))),
        ),
        (
            "no ID",
            describe_response(&instances(
                &MEMBER.replace("<InstanceId>i-1234567890abcdef0</InstanceId>", ""),
            )),
        ),
        (
            "no state",
            describe_response(&instances(
                &MEMBER.replace("<LifecycleState>InService</LifecycleState>", ""),
            )),
        ),
        (
            "empty state",
            describe_response(&instances(&MEMBER.replace("InService", ""))),
        ),
        (
            "duplicate state",
            describe_response(&instances(&MEMBER.replace(
                "</member>",
                "<LifecycleState>Terminating:Wait</LifecycleState></member>",
            ))),
        ),
        (
            "state split by a comment",
            describe_response(&instances(
                &MEMBER.replace("InService", "InService<!-- x -->Extra"),
            )),
        ),
        (
            "ID split by a comment",
            describe_response(&instances(
                &MEMBER.replace(INSTANCE, "i-1234567890abcdef0<!-- x -->9"),
            )),
        ),
        (
            "page token in CDATA",
            describe_response(&format!(
                "{}<NextToken><![CDATA[next]]></NextToken>",
                instances(MEMBER)
            )),
        ),
        (
            "state behind CDATA",
            describe_response(&instances(
                &MEMBER.replace("InService", "<![CDATA[Not]]>InService"),
            )),
        ),
        (
            "next page",
            describe_response("<AutoScalingInstances/><NextToken>next</NextToken>"),
        ),
        (
            "cut off right after </member>",
            describe_response(&instances(MEMBER))
                .split_once("</member>")
                .map(|(head, _)| format!("{head}</member>"))
                .unwrap(),
        ),
        (
            "cut off right after </AutoScalingInstances>",
            describe_response(&instances(MEMBER))
                .split_once("</AutoScalingInstances>")
                .map(|(head, _)| format!("{head}</AutoScalingInstances>"))
                .unwrap(),
        ),
    ] {
        assert!(parse_instance_lifecycle(&body, INSTANCE).is_err(), "{case}");
    }
}
